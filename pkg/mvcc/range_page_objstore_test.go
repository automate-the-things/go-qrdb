// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package mvcc

import (
	"bytes"
	"context"
	"io"
	"sync/atomic"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objmemory "github.com/jeremyhahn/go-objstore/pkg/memory"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// valueMark begins every value the object-read test writes, so a read of an
// object that holds a value is told from a read of a metadata object.
const valueMark = "value-of-"

// countingObjects counts the objects read from it that hold a value.
type countingObjects struct {
	objcommon.Storage
	values *atomic.Int64
}

func (c countingObjects) Get(name string) (io.ReadCloser, error) {
	return c.GetWithContext(context.Background(), name)
}

func (c countingObjects) GetWithContext(ctx context.Context, name string) (io.ReadCloser, error) {
	rc, err := c.Storage.GetWithContext(ctx, name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	body, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	if bytes.Contains(body, []byte(valueMark)) {
		c.values.Add(1)
	}
	return io.NopCloser(bytes.NewReader(body)), nil
}

// TestRangePage_ObjectReadsOfAPage: over live object storage, which loads an
// iterator's values when the iterator is opened, a limited page reads the
// value objects of the keys it answers and no others, at the current and at a
// past revision, and a keys-only range reads none (#3865).
func TestRangePage_ObjectReadsOfAPage(t *testing.T) {
	var values atomic.Int64
	const provider = "qrdb-mvcc-range-page-objects"
	if err := objstore.RegisterProvider(provider, objstore.ProviderCredentials{}, func(settings map[string]string, creds objcommon.Credentials) (objcommon.Storage, error) {
		store := objmemory.New()
		if err := store.Configure(settings, creds); err != nil {
			return nil, err
		}
		return countingObjects{Storage: store, values: &values}, nil
	}); err != nil {
		t.Fatalf("register provider: %v", err)
	}
	backend, err := objstore.New(provider, map[string]string{})
	if err != nil {
		t.Fatalf("objstore.New: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	s, err := New(backend)
	if err != nil {
		t.Fatalf("mvcc.New: %v", err)
	}
	for _, k := range []string{"ka", "kb", "kc", "kd", "ke", "kf"} {
		if _, err := s.Put([]byte(k), []byte(valueMark+k), 0); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
	past := s.CurrentRevision()
	if _, err := s.Put([]byte("kf"), []byte(valueMark+"kf again"), 0); err != nil {
		t.Fatalf("put: %v", err)
	}
	page := service.WithPage(service.RangePage{Limit: 2})
	for _, tc := range []struct {
		name string
		end  []byte
		opts []service.RangeOption
		want int64
	}{
		{"page", []byte("l"), []service.RangeOption{page}, 2},
		{"page at a past revision", []byte("l"), []service.RangeOption{page, service.WithRevision(past)}, 2},
		{"single-key page", nil, []service.RangeOption{page}, 1},
		{"keys-only range", []byte("l"), []service.RangeOption{service.WithKeysOnly()}, 0},
	} {
		values.Store(0)
		kvs, _, _, err := s.Range([]byte("ka"), tc.end, tc.opts...)
		if err != nil || len(kvs) == 0 || string(kvs[0].Key) != "ka" {
			t.Fatalf("%s = %d keys, %v; want ka first", tc.name, len(kvs), err)
		}
		if got := values.Load(); got != tc.want {
			t.Errorf("%s read %d value objects, want %d", tc.name, got, tc.want)
		}
	}
}
