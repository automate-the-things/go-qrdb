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

package lifecycle

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// TestHomeEpochPlace_Pebble proves a home on disk is named by its directory,
// open or closed, and that a tenant without a home has none.
func TestHomeEpochPlace_Pebble(t *testing.T) {
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")

	dir, records, remote, err := f.homes.HomeEpochPlace("acme")
	if err != nil || dir != "" || records != nil || remote {
		t.Fatalf("HomeEpochPlace with no home = %q, %v, %v, %v; want none", dir, records, remote, err)
	}
	openHome(t, f.homes, tb)
	for _, homes := range []*LocalTenantHomes{f.homes, f.newHomes(t)} {
		dir, records, remote, err = homes.HomeEpochPlace("acme")
		if err != nil || dir != homes.HomeDir("acme") || records != nil || remote {
			t.Fatalf("HomeEpochPlace = %q, %v, %v, %v; want the home directory", dir, records, remote, err)
		}
	}
	if _, _, _, err := f.homes.HomeEpochPlace("../acme"); err == nil {
		t.Fatal("HomeEpochPlace accepted a tenant ID that is a path")
	}
}

// TestHomeEpochPlace_Memory proves the records of a closed memory home are
// returned as they are kept, under the epoch they were encrypted under.
func TestHomeEpochPlace_Memory(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	epoch, err := tb.Barrier().EpochBarrier().Rotate(ctx)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if err := openHome(t, mem, tb).Store().Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}

	dir, records, remote, err := mem.HomeEpochPlace("acme")
	if err != nil || dir != "" || remote {
		t.Fatalf("HomeEpochPlace = %q, %v, %v; want records only", dir, remote, err)
	}
	if len(records) < 8 {
		t.Fatalf("HomeEpochPlace returned %d bytes of records; want a ciphertext", len(records))
	}
	if got := binary.BigEndian.Uint64(records); got != epoch {
		t.Fatalf("records name epoch %d; want %d", got, epoch)
	}
}

// TestHomeEpochPlace_Objstore proves a node that keeps homes in an object store
// always reports one there: a missing local directory does not say the bucket
// holds nothing.
func TestHomeEpochPlace_Objstore(t *testing.T) {
	f := encryptedHomeFixture(t)
	obj := f.newHomesOn(t, database.BackendObjstore)
	if _, _, remote, err := obj.HomeEpochPlace("acme"); err != nil || !remote {
		t.Fatalf("HomeEpochPlace with no local directory = remote %v, %v; want true, nil", remote, err)
	}
	if err := os.MkdirAll(obj.HomeDir("acme"), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if _, _, remote, err := obj.HomeEpochPlace("acme"); err != nil || !remote {
		t.Fatalf("HomeEpochPlace = remote %v, %v; want true, nil", remote, err)
	}
}

// TestHomeEpochPlace_Closing proves a home whose records are being replaced is
// an error rather than an answer about to be wrong.
func TestHomeEpochPlace_Closing(t *testing.T) {
	f := encryptedHomeFixture(t)
	h := openHome(t, f.homes, f.addTenant(t, "acme"))
	f.homes.mu.Lock()
	f.homes.closing["acme"] = h
	f.homes.mu.Unlock()
	_, _, _, err := f.homes.HomeEpochPlace("acme")
	f.homes.mu.Lock()
	delete(f.homes.closing, "acme")
	f.homes.mu.Unlock()
	if !errors.Is(err, ErrLocalHomeClosing) {
		t.Fatalf("HomeEpochPlace of a closing home = %v; want ErrLocalHomeClosing", err)
	}
}
