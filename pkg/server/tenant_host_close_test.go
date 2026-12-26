// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestTenantHost_CloseDoesNotSealSharedBarrier reproduces #1904 cause 2: a
// volume move (and its cancel/copy-back) keeps two stores of one tenant open
// on the same TenantBarrier -- the per-tenant host on the source pool and the
// one on the destination pool. Closing one of them must leave the barrier
// unsealed for the other: quicraft's Host.Close seals every barrier it was
// given, so before the fix the surviving host's next WAL/MANIFEST write failed
// with "barrier is sealed" and Pebble wedged the node.
func TestTenantHost_CloseDoesNotSealSharedBarrier(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	srcRoot, tb := registerVolumeTenant(t, reg, "mv")
	dstRoot := t.TempDir()
	ctx := context.Background()

	src, err := newTenantHost(ctx, "mv", srcRoot, tb, qrdbconfig.ImportSessionConfig{}, qrdbconfig.IndexConfig{}, qrdbconfig.TimeSeriesConfig{}, qrdbconfig.RaftConfig{}, nil, volTestLogger())
	if err != nil {
		t.Fatalf("newTenantHost(src): %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	dst, err := newTenantHost(ctx, "mv", dstRoot, tb, qrdbconfig.ImportSessionConfig{}, qrdbconfig.IndexConfig{}, qrdbconfig.TimeSeriesConfig{}, qrdbconfig.RaftConfig{}, nil, volTestLogger())
	if err != nil {
		t.Fatalf("newTenantHost(dst): %v", err)
	}
	t.Cleanup(func() { _ = dst.Close() })

	if err := src.services.KV.Put(ctx, "before", []byte("1")); err != nil {
		t.Fatalf("src KV.Put: %v", err)
	}

	// The move cancels: the destination host is closed while the source
	// host stays the tenant's live store.
	if err := dst.Close(); err != nil {
		t.Fatalf("dst Close: %v", err)
	}

	if err := src.services.KV.Put(ctx, "after", []byte("2")); err != nil {
		t.Fatalf("src KV.Put after the other host closed: %v", err)
	}
	got, err := src.services.KV.Get(ctx, "after")
	if err != nil || string(got) != "2" {
		t.Fatalf("src KV.Get(after) = %q, %v; want \"2\"", got, err)
	}
	if tb.IsSealed() || tb.Barrier().EpochBarrier().IsSealed() {
		t.Fatal("closing one tenant host sealed the TenantBarrier the other host still uses")
	}

	// The barrier's lifecycle stays with its owner: the registry still
	// seals it.
	if err := src.Close(); err != nil {
		t.Fatalf("src Close: %v", err)
	}
	if err := reg.SealTenant("mv"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if !tb.IsSealed() {
		t.Fatal("SealTenant left the barrier unsealed")
	}
}
