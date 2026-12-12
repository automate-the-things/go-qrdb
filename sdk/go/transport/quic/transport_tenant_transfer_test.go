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
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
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
