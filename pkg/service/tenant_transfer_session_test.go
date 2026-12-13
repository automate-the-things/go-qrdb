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

package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// wireCapBytes is the smallest of the transports' message caps (gRPC,
// REST, QUIC and MCP all admit 4 MiB): a bundle above it cannot travel as
// one message on any of them.
const wireCapBytes = 4 << 20

// sessionTransfer is an exporting and an importing BackupService over
// real database managers.
type sessionTransfer struct {
	exporter   *BackupService
	importer   *BackupService
	dstMgr     *database.Manager
	dstTenants undoingTransferTenants
	keyRef     string
	bulk       map[string]string
}

// newSessionTransfer seeds tenant acme with a small database and a bulk
// one of incompressible values large enough that its bundle exceeds
// wireCapBytes.
func newSessionTransfer(t *testing.T) *sessionTransfer {
	t.Helper()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	bulk := make(map[string]string, 80)
	for i := 0; i < 80; i++ {
		v := make([]byte, 64<<10)
		if _, err := rand.Read(v); err != nil {
			t.Fatalf("rand: %v", err)
		}
		bulk[fmt.Sprintf("b/%03d", i)] = string(v)
	}
	seedTransferDatabase(t, srcMgr, "acme", "bulk", bulk)
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)

	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants))
	SetTenantTransferStore(importer, dstStore, dstStore)
	return &sessionTransfer{
		exporter: exporter, importer: importer, dstMgr: dstMgr, dstTenants: dstTenants,
		keyRef: writeTestKeyFile(t, 0xEA), bulk: bulk,
	}
}

// download reads an export transfer to its end, chunk by chunk, failing
// when a chunk is larger than TenantTransferChunkBytes.
func download(t *testing.T, ctx context.Context, svc *BackupService, transferID string, size uint64) []byte {
	t.Helper()
	var out []byte
	for {
		chunk, err := svc.ReadTenantExport(ctx, transferID, uint64(len(out)))
		if err != nil {
			t.Fatalf("ReadTenantExport at %d: %v", len(out), err)
		}
		if len(chunk.Data) > TenantTransferChunkBytes {
			t.Fatalf("export chunk of %d bytes, want at most %d", len(chunk.Data), TenantTransferChunkBytes)
		}
		out = append(out, chunk.Data...)
		if chunk.EOF {
			break
		}
		if len(chunk.Data) == 0 {
			t.Fatalf("empty chunk before the end at %d of %d", len(out), size)
		}
	}
	if uint64(len(out)) != size {
		t.Fatalf("downloaded %d bytes, the export announced %d", len(out), size)
	}
	return out
}

// upload stages bundle in TenantTransferChunkBytes pieces.
func upload(t *testing.T, ctx context.Context, svc *BackupService, transferID string, bundle []byte) {
	t.Helper()
	for seq := uint64(0); len(bundle) > 0; seq++ {
		n := min(len(bundle), TenantTransferChunkBytes)
		if err := svc.AppendTenantImport(ctx, transferID, seq, bundle[:n]); err != nil {
			t.Fatalf("AppendTenantImport seq %d: %v", seq, err)
		}
		bundle = bundle[n:]
	}
}

func sessionAdmin() *OnboardTenantRequest {
	return &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}
}

// TestTenantTransferSession_RoundTripOverWireCap moves a bundle larger
// than every transport's message cap through an export transfer and an
// import transfer, no piece larger than TenantTransferChunkBytes, and the
// imported tenant holds every pair.
func TestTenantTransferSession_RoundTripOverWireCap(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)

	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	if exp.TransferID == "" || len(exp.Bundle) != 0 {
		t.Fatalf("export of %d bytes: transfer %q, inline %d bytes; want a transfer and nothing inline", exp.Size, exp.TransferID, len(exp.Bundle))
	}
	if exp.Size <= wireCapBytes {
		t.Fatalf("bundle is %d bytes, want more than %d for this test to mean anything", exp.Size, wireCapBytes)
	}
	bundle := download(t, ctx, x.exporter, exp.TransferID, exp.Size)
	if _, err := DecodeTenantBundle(bundle); err != nil {
		t.Fatalf("downloaded bundle does not decode: %v", err)
	}
	// The final read released the transfer.
	var notFound *TenantTransferNotFoundError
	if _, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0); !errors.As(err, &notFound) {
		t.Fatalf("read after the end = %v, want TenantTransferNotFoundError", err)
	}

	id, err := x.importer.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	upload(t, ctx, x.importer, id, bundle)
	if _, err := x.dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant exists before commit: %v", err)
	}
	res, err := x.importer.CommitTenantImport(ctx, id)
	if err != nil {
		t.Fatalf("CommitTenantImport: %v", err)
	}
	if res.TenantID != "acme" || len(res.Databases) != 2 {
		t.Fatalf("imported = %+v, want acme with two databases", res)
	}
	if got := readTransferDatabase(t, x.dstMgr, "acme", "bulk"); !equalStringMaps(got, x.bulk) {
		t.Fatalf("bulk database: %d pairs imported, want %d equal pairs", len(got), len(x.bulk))
	}
	if _, err := x.importer.CommitTenantImport(ctx, id); !errors.As(err, &notFound) {
		t.Fatalf("second commit = %v, want TenantTransferNotFoundError", err)
	}
}

// TestTenantTransferSession_SmallExportInline: a bundle that fits one
// chunk comes back inline, with no transfer left open.
func TestTenantTransferSession_SmallExportInline(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"o/1": "widget"})
	svc := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationPrefix}), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	exp, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xEB)})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	if exp.TransferID != "" || len(exp.Bundle) == 0 || uint64(len(exp.Bundle)) != exp.Size {
		t.Fatalf("small export: transfer %q, inline %d of %d bytes; want the whole bundle inline", exp.TransferID, len(exp.Bundle), exp.Size)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfers open after an inline export, want 0", n)
	}
}

// TestTenantTransferSession_TamperedChunkNeverPublishes: a bundle whose
// last staged chunk was altered is verified in full at commit and
// refused, and no tenant is created.
func TestTenantTransferSession_TamperedChunkNeverPublishes(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)
	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	bundle := download(t, ctx, x.exporter, exp.TransferID, exp.Size)
	bundle[len(bundle)-1] ^= 0x01

	id, err := x.importer.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	upload(t, ctx, x.importer, id, bundle)
	_, err = x.importer.CommitTenantImport(ctx, id)
	var tampered *TenantBundleTamperedError
	if !errors.As(err, &tampered) {
		t.Fatalf("commit of a tampered bundle = %v, want TenantBundleTamperedError", err)
	}
	if _, err := x.dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("a refused bundle left its tenant behind: %v", err)
	}
	if names, _ := x.dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("a refused bundle left databases behind: %v", names)
	}
}

// TestTenantTransferSession_AppendSequence: each chunk must be the next
// in sequence; a replay of the last chunk with the same bytes is a no-op,
// anything else is refused and stages nothing.
func TestTenantTransferSession_AppendSequence(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var seqErr *TenantTransferSequenceError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("b")); !errors.As(err, &seqErr) {
		t.Fatalf("first append at seq 1 = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("a")); err != nil {
		t.Fatalf("append seq 0: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("a")); err != nil {
		t.Fatalf("identical replay of seq 0: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("x")); !errors.As(err, &seqErr) {
		t.Fatalf("replay of seq 0 with other bytes = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 2, []byte("c")); !errors.As(err, &seqErr) {
		t.Fatalf("append skipping seq 1 = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("b")); err != nil {
		t.Fatalf("append seq 1: %v", err)
	}
	if got := svc.stagedTenantImport(id); !bytes.Equal(got, []byte("ab")) {
		t.Fatalf("staged %q, want %q", got, "ab")
	}
}

// TestTenantTransferSession_Limits: a chunk over TenantTransferChunkBytes
// and an empty chunk are refused; a bundle over the size cap is refused
// and its transfer released; Begin with a bundle inline or an unknown
// rung is refused.
func TestTenantTransferSession_Limits(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)

	var inline *TenantTransferInlineBundleError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Bundle: []byte("x"), Isolation: tenant.IsolationPrefix}); !errors.As(err, &inline) {
		t.Fatalf("Begin with an inline bundle = %v, want TenantTransferInlineBundleError", err)
	}
	var isoErr *TenantImportIsolationError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: "shard"}); !errors.As(err, &isoErr) {
		t.Fatalf("Begin on an unknown rung = %v, want TenantImportIsolationError", err)
	}

	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var chunkErr *TenantTransferChunkError
	if err := svc.AppendTenantImport(ctx, id, 0, make([]byte, TenantTransferChunkBytes+1)); !errors.As(err, &chunkErr) {
		t.Fatalf("oversized chunk = %v, want TenantTransferChunkError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, nil); !errors.As(err, &chunkErr) {
		t.Fatalf("empty chunk = %v, want TenantTransferChunkError", err)
	}

	svc.transferMaxBytes = 3
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("ab")); err != nil {
		t.Fatalf("append within the cap: %v", err)
	}
	var tooLarge *TenantTransferTooLargeError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("cd")); !errors.As(err, &tooLarge) {
		t.Fatalf("append over the cap = %v, want TenantTransferTooLargeError", err)
	}
	var notFound *TenantTransferNotFoundError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("c")); !errors.As(err, &notFound) {
		t.Fatalf("append after the cap refusal = %v, want TenantTransferNotFoundError", err)
	}
}

// TestTenantTransferSession_OpenLimit: no more than
// TenantTransferMaxOpen transfers are open on a node at once, and an
// abort frees a slot.
func TestTenantTransferSession_OpenLimit(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	var first string
	for i := 0; i < TenantTransferMaxOpen; i++ {
		id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
		if err != nil {
			t.Fatalf("Begin %d: %v", i, err)
		}
		if i == 0 {
			first = id
		}
	}
	var limit *TenantTransferLimitError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); !errors.As(err, &limit) {
		t.Fatalf("Begin over the limit = %v, want TenantTransferLimitError", err)
	}
	if err := svc.AbortTenantImport(ctx, first); err != nil {
		t.Fatalf("AbortTenantImport: %v", err)
	}
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); err != nil {
		t.Fatalf("Begin after an abort: %v", err)
	}
}

// TestTenantTransferSession_OwnerAndExpiry: a transfer answers only the
// identity that began it, and one idle past TenantTransferIdleTimeout is
// gone.
func TestTenantTransferSession_OwnerAndExpiry(t *testing.T) {
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	now := time.Unix(1_000_000, 0)
	svc.transferNow = func() time.Time { return now }

	alice := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice"})
	bob := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "bob"})
	id, err := svc.BeginTenantImport(alice, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var notFound *TenantTransferNotFoundError
	if err := svc.AppendTenantImport(bob, id, 0, []byte("a")); !errors.As(err, &notFound) {
		t.Fatalf("append by another identity = %v, want TenantTransferNotFoundError", err)
	}
	if err := svc.AbortTenantImport(bob, id); !errors.As(err, &notFound) {
		t.Fatalf("abort by another identity = %v, want TenantTransferNotFoundError", err)
	}
	if err := svc.AppendTenantImport(alice, id, 0, []byte("a")); err != nil {
		t.Fatalf("append by the owner: %v", err)
	}
	now = now.Add(TenantTransferIdleTimeout + time.Second)
	if err := svc.AppendTenantImport(alice, id, 1, []byte("b")); !errors.As(err, &notFound) {
		t.Fatalf("append after the idle timeout = %v, want TenantTransferNotFoundError", err)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfers open after expiry, want 0", n)
	}
}

// TestTenantTransferSession_ReadOffset: a read past the end is refused,
// and an earlier offset may be read again until the end is reached.
func TestTenantTransferSession_ReadOffset(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)
	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	var offErr *TenantTransferOffsetError
	if _, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, exp.Size+1); !errors.As(err, &offErr) {
		t.Fatalf("read past the end = %v, want TenantTransferOffsetError", err)
	}
	a, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0)
	if err != nil {
		t.Fatalf("read 0: %v", err)
	}
	b, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0)
	if err != nil {
		t.Fatalf("re-read 0: %v", err)
	}
	if !bytes.Equal(a.Data, b.Data) || a.EOF {
		t.Fatalf("re-read of offset 0 differs or claims the end")
	}
}
