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

package vector

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"
)

// A read the disk fails is reported as that failure: the vector is neither
// missing nor, for a delete, gone.
func TestVectorReadErrorIsNotNotFound(t *testing.T) {
	for name, call := range map[string]func(*PebbleVectorStorage) error{
		"get": func(s *PebbleVectorStorage) error {
			_, err := s.GetVector(context.Background(), "docs", 1)
			return err
		},
		"delete": func(s *PebbleVectorStorage) error {
			return s.DeleteVector(context.Background(), "docs", 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var armed atomic.Bool
			fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
				if armed.Load() && (op.Kind == errorfs.OpFileRead ||
					op.Kind == errorfs.OpFileReadAt || op.Kind == errorfs.OpOpen) {
					return errorfs.ErrInjected
				}
				return nil
			}))
			s, err := NewPebbleVectorStorage(DefaultConfig("/vec"), &testLogger{}, func(o *pebble.Options) {
				o.FS = fs
				o.Cache = pebble.NewCache(1)
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.Close() })
			require.NoError(t, s.CreateNamespace(ctx, &NamespaceInfo{Name: "docs", Dimension: 2}))
			require.NoError(t, s.UpsertVector(ctx, "docs", &VectorValue{ID: 1, Version: 1, Embedding: []float32{1, 2}}))
			// Out of the memtable, so that a read reaches the filesystem.
			require.NoError(t, s.db.Flush())

			armed.Store(true)
			err = call(s)
			armed.Store(false)
			require.ErrorIs(t, err, errorfs.ErrInjected)
			require.NotErrorIs(t, err, ErrVectorNotFound)

			got, err := s.GetVector(ctx, "docs", 1)
			require.NoError(t, err)
			require.Equal(t, []float32{1, 2}, got.Embedding)
			_, err = s.GetVector(ctx, "docs", 2)
			require.ErrorIs(t, err, ErrVectorNotFound)
		})
	}
}
