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

package quic

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantxfer"
)

func TestQUICExportTenant_Success(t *testing.T) {
	srv, tr := startE2EServer(t)
	seen := make(chan []byte, 1)
	srv.SetResponder("backup.ExportTenant", func(payload []byte) (uint16, []byte) {
		seen <- payload
		return wire.StatusOK, mustMarshal(&pb.BackupExportTenantResponse{
			BundleId: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed"),
		})
	})
	result, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{
		TenantID: "acme", KeyProviderID: "kp-1", KeyRef: "tenant.key",
	})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	var got pb.BackupExportTenantRequest
	if err := proto.Unmarshal(<-seen, &got); err != nil {
		t.Fatalf("decode request: %v", err)
	}
	if got.GetTenantId() != "acme" || got.GetKeyProviderId() != "kp-1" || got.GetKeyRef() != "tenant.key" {
		t.Fatalf("request = %v, want tenant acme, provider kp-1, key tenant.key", &got)
	}
	if result.BundleID != "tb-1" || !slices.Equal(result.Databases, []string{"orders"}) || !bytes.Equal(result.Bundle, []byte("sealed")) {
		t.Fatalf("result = %+v, want the server's bundle", result)
	}
}

func TestQUICImportTenant_Success(t *testing.T) {
	srv, tr := startE2EServer(t)
	seen := make(chan []byte, 1)
	srv.SetResponder("backup.ImportTenant", func(payload []byte) (uint16, []byte) {
		seen <- payload
		return wire.StatusOK, mustMarshal(&pb.BackupImportTenantResponse{
			BundleId: "tb-1", TenantId: "acme", Isolation: "barrier", Databases: []string{"orders"},
		})
	})
	result, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{
		Bundle: []byte("sealed"), Isolation: "barrier", DecryptionKeyRef: "dek",
	})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	var got pb.BackupImportTenantRequest
	if err := proto.Unmarshal(<-seen, &got); err != nil {
		t.Fatalf("decode request: %v", err)
	}
	if !bytes.Equal(got.GetBundle(), []byte("sealed")) || got.GetIsolation() != "barrier" || got.GetDecryptionKeyRef() != "dek" {
		t.Fatalf("request = %v, want the bundle on barrier with key dek", &got)
	}
	if result.BundleID != "tb-1" || result.TenantID != "acme" || result.Isolation != "barrier" || !slices.Equal(result.Databases, []string{"orders"}) {
		t.Fatalf("result = %+v, want tenant acme on barrier", result)
	}
}

func TestQUICTenantTransfer_NilRequest(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.ExportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.BackupExportTenantResponse{BundleId: "tb-1"})
	})
	srv.SetResponder("backup.ImportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.BackupImportTenantResponse{BundleId: "tb-1"})
	})
	if result, err := tr.ExportTenant(context.Background(), nil); err != nil || result.BundleID != "tb-1" {
		t.Fatalf("ExportTenant(nil) = %+v, %v", result, err)
	}
	if result, err := tr.ImportTenant(context.Background(), nil); err != nil || result.BundleID != "tb-1" {
		t.Fatalf("ImportTenant(nil) = %+v, %v", result, err)
	}
}

func TestQUICTenantTransfer_ServerError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.ExportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("refused")
	})
	srv.SetResponder("backup.ImportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("refused")
	})
	_, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	assertQuicRequestError(t, err)
	_, err = tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: []byte("x")})
	assertQuicRequestError(t, err)
}

// A reply that is not the response message is a RequestError, not a result.
func TestQUICTenantTransfer_BadReply(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.ExportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte{0xff, 0xff, 0xff}
	})
	srv.SetResponder("backup.ImportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte{0xff, 0xff, 0xff}
	})
	_, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	assertQuicRequestError(t, err)
	_, err = tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: []byte("x")})
	assertQuicRequestError(t, err)
}

// A request proto cannot encode (a string field that is not UTF-8) fails
// before anything is sent.
func TestQUICTenantTransfer_UnencodableRequest(t *testing.T) {
	_, tr := startE2EServer(t)
	_, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "\xff"})
	assertQuicRequestError(t, err)
	_, err = tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Isolation: "\xff"})
	assertQuicRequestError(t, err)
}

func TestQUICTenantTransfer_AfterClose(t *testing.T) {
	_, err := newQuicClosed().ExportTenant(context.Background(), nil)
	assertQuicClosed(t, err)
	_, err = newQuicClosed().ImportTenant(context.Background(), nil)
	assertQuicClosed(t, err)
}

// quicImportRecorder answers the import transfer methods and records them.
type quicImportRecorder struct {
	mu         sync.Mutex
	calls      []string
	staged     []byte
	failAppend bool
	failCommit bool
}

func (r *quicImportRecorder) record(m string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, m)
}

func (r *quicImportRecorder) called() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func (r *quicImportRecorder) install(t *testing.T, srv *e2eServer) {
	t.Helper()
	srv.SetResponder("backup.ImportTenantBegin", func(_ []byte) (uint16, []byte) {
		r.record("begin")
		return wire.StatusOK, mustMarshal(&pb.BackupImportTenantBeginResponse{TransferId: "tx-1"})
	})
	srv.SetResponder("backup.ImportTenantAppend", func(payload []byte) (uint16, []byte) {
		r.record("append")
		if r.failAppend {
			return wire.StatusError, []byte("append refused")
		}
		var req pb.BackupImportTenantAppendRequest
		if err := proto.Unmarshal(payload, &req); err != nil || req.GetTransferId() != "tx-1" {
			t.Errorf("append request = %v (%v), want transfer tx-1", &req, err)
		}
		r.mu.Lock()
		r.staged = append(r.staged, req.GetData()...)
		r.mu.Unlock()
		return wire.StatusOK, mustMarshal(&pb.BackupImportTenantAppendResponse{})
	})
	srv.SetResponder("backup.ImportTenantCommit", func(_ []byte) (uint16, []byte) {
		r.record("commit")
		if r.failCommit {
			return wire.StatusError, []byte("commit refused")
		}
		return wire.StatusOK, mustMarshal(&pb.BackupImportTenantResponse{BundleId: "tb-1", TenantId: "acme"})
	})
	srv.SetResponder("backup.ImportTenantAbort", func(_ []byte) (uint16, []byte) {
		r.record("abort")
		return wire.StatusOK, mustMarshal(&pb.BackupImportTenantAbortResponse{})
	})
}

func quicChunkedBundle(t *testing.T) []byte {
	t.Helper()
	bundle := bytes.Repeat([]byte("q"), tenantxfer.ChunkBytes+7)
	if !tenantxfer.Chunked(bundle) {
		t.Fatal("bundle is not chunked")
	}
	return bundle
}

func TestQUICExportTenant_ChunkedReadsEveryChunk(t *testing.T) {
	srv, tr := startE2EServer(t)
	bundle := []byte("a sealed bundle in chunks")
	var mu sync.Mutex
	var offsets []uint64
	srv.SetResponder("backup.ExportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.BackupExportTenantResponse{BundleId: "tb-1", TransferId: "tx-1", BundleSize: uint64(len(bundle))})
	})
	srv.SetResponder("backup.ExportTenantRead", func(payload []byte) (uint16, []byte) {
		var req pb.BackupExportTenantReadRequest
		if err := proto.Unmarshal(payload, &req); err != nil || req.GetTransferId() != "tx-1" {
			return wire.StatusError, []byte("unknown transfer")
		}
		mu.Lock()
		offsets = append(offsets, req.GetOffset())
		mu.Unlock()
		end := min(int(req.GetOffset())+8, len(bundle))
		return wire.StatusOK, mustMarshal(&pb.BackupExportTenantReadResponse{Data: bundle[req.GetOffset():end], Eof: end == len(bundle)})
	})
	result, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if !bytes.Equal(result.Bundle, bundle) || result.BundleID != "tb-1" {
		t.Fatalf("result = %+v, want the reassembled bundle", result)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []uint64{0, 8, 16, 24}; !slices.Equal(offsets, want) {
		t.Errorf("read offsets = %v, want %v", offsets, want)
	}
}

func TestQUICExportTenant_ChunkedReadError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.ExportTenant", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.BackupExportTenantResponse{BundleId: "tb-1", TransferId: "tx-1", BundleSize: 10})
	})
	srv.SetResponder("backup.ExportTenantRead", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("transfer expired")
	})
	_, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	assertQuicRequestError(t, err)
}

func TestQUICImportTenant_ChunkedBeginAppendCommit(t *testing.T) {
	srv, tr := startE2EServer(t)
	rec := &quicImportRecorder{}
	rec.install(t, srv)
	bundle := quicChunkedBundle(t)
	result, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: bundle, Isolation: "prefix"})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if result.TenantID != "acme" {
		t.Errorf("result = %+v, want tenant acme", result)
	}
	if want := []string{"begin", "append", "append", "commit"}; !slices.Equal(rec.called(), want) {
		t.Errorf("calls = %v, want %v", rec.called(), want)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if !bytes.Equal(rec.staged, bundle) {
		t.Errorf("staged %d bytes, want the %d byte bundle", len(rec.staged), len(bundle))
	}
}

func TestQUICImportTenant_ChunkedAppendFailureAborts(t *testing.T) {
	srv, tr := startE2EServer(t)
	rec := &quicImportRecorder{failAppend: true}
	rec.install(t, srv)
	_, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: quicChunkedBundle(t), Isolation: "prefix"})
	assertQuicRequestError(t, err)
	if want := []string{"begin", "append", "abort"}; !slices.Equal(rec.called(), want) {
		t.Errorf("calls = %v, want %v", rec.called(), want)
	}
}

func TestQUICImportTenant_ChunkedCommitFailure(t *testing.T) {
	srv, tr := startE2EServer(t)
	rec := &quicImportRecorder{failCommit: true}
	rec.install(t, srv)
	_, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: quicChunkedBundle(t), Isolation: "prefix"})
	assertQuicRequestError(t, err)
	if want := []string{"begin", "append", "append", "commit"}; !slices.Equal(rec.called(), want) {
		t.Errorf("calls = %v, want %v", rec.called(), want)
	}
}

func TestQUICImportTenant_ChunkedBeginFailure(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.ImportTenantBegin", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("begin refused")
	})
	_, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: quicChunkedBundle(t), Isolation: "prefix"})
	assertQuicRequestError(t, err)
}

// Backup requests a proto cannot encode fail before anything is sent, and
// replies that are not the response message are RequestErrors.
func TestQUICBackupCalls_UnencodableRequestAndBadReply(t *testing.T) {
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	_, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "\xff"})
	assertQuicRequestError(t, err)
	_, err = tr.GetBackup(ctx, "\xff")
	assertQuicRequestError(t, err)
	assertQuicRequestError(t, tr.DeleteBackup(ctx, "\xff"))
	_, err = tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "\xff"})
	assertQuicRequestError(t, err)
	_, err = tr.VerifyBackup(ctx, "\xff")
	assertQuicRequestError(t, err)

	for _, m := range []string{"backup.List", "backup.Restore"} {
		srv.SetResponder(m, func(_ []byte) (uint16, []byte) {
			return wire.StatusOK, []byte{0xff, 0xff, 0xff}
		})
	}
	_, err = tr.ListBackups(ctx)
	assertQuicRequestError(t, err)
	_, err = tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b-1"})
	assertQuicRequestError(t, err)
}

// The deleted-tenant calls return a RequestError on a refused or
// undecodable reply, and a ClosedError after Close.
func TestQUICDeletedTenantCalls_Failures(t *testing.T) {
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	srv.SetResponder("tenant.ReconcileDeleted", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("refused")
	})
	_, err := tr.ReconcileDeletedTenants(ctx)
	assertQuicRequestError(t, err)
	for _, m := range []string{"tenant.ReconcileDeleted", "tenant.ListDeleted"} {
		srv.SetResponder(m, func(_ []byte) (uint16, []byte) {
			return wire.StatusOK, []byte{0xff, 0xff, 0xff}
		})
	}
	_, err = tr.ReconcileDeletedTenants(ctx)
	assertQuicRequestError(t, err)
	_, err = tr.ListDeletedTenants(ctx, nil)
	assertQuicRequestError(t, err)
	_, err = newQuicClosed().ReconcileDeletedTenants(ctx)
	assertQuicClosed(t, err)
}
