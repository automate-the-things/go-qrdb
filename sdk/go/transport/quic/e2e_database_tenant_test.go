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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/initproof"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Database (JSON wire)
// ---------------------------------------------------------------------------

func TestE2E_CreateDatabase_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.Create", func(_ []byte) (uint16, []byte) {
		info := transport.DatabaseInfo{Name: "db", Backend: "local", Status: "open"}
		b, _ := json.Marshal(info)
		return wire.StatusOK, b
	})
	resp, err := tr.CreateDatabase(context.Background(), transport.CreateDatabaseRequest{Name: "db"})
	if err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if resp.Name != "db" {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestE2E_GetDatabase_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.Get", func(_ []byte) (uint16, []byte) {
		info := transport.DatabaseInfo{Name: "db", Status: "open"}
		b, _ := json.Marshal(info)
		return wire.StatusOK, b
	})
	resp, err := tr.GetDatabase(context.Background(), "db")
	if err != nil {
		t.Fatalf("GetDatabase: %v", err)
	}
	if resp.Name != "db" {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestE2E_ListDatabases_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.List", func(_ []byte) (uint16, []byte) {
		infos := []transport.DatabaseInfo{
			{Name: "a"}, {Name: "b"},
		}
		b, _ := json.Marshal(infos)
		return wire.StatusOK, b
	})
	resp, err := tr.ListDatabases(context.Background())
	if err != nil {
		t.Fatalf("ListDatabases: %v", err)
	}
	if len(resp) != 2 {
		t.Fatalf("resp = %v", resp)
	}
}

func TestE2E_DropDatabase_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.Drop", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	if err := tr.DropDatabase(context.Background(), "db"); err != nil {
		t.Fatalf("DropDatabase: %v", err)
	}
}

func TestE2E_UpdateDatabaseProtocol_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateProtocol", func(_ []byte) (uint16, []byte) {
		info := transport.DatabaseInfo{Name: "db"}
		b, _ := json.Marshal(info)
		return wire.StatusOK, b
	})
	resp, err := tr.UpdateDatabaseProtocol(context.Background(), transport.UpdateDatabaseProtocolRequest{
		Name: "db", MySQL: true,
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseProtocol: %v", err)
	}
	if resp.Name != "db" {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestE2E_UpdateDatabaseEtcd_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateEtcd", func(_ []byte) (uint16, []byte) {
		info := transport.DatabaseInfo{Name: "db"}
		b, _ := json.Marshal(info)
		return wire.StatusOK, b
	})
	resp, err := tr.UpdateDatabaseEtcd(context.Background(), transport.UpdateDatabaseEtcdRequest{
		Name: "db", Enabled: true, ListenAddr: ":2379",
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseEtcd: %v", err)
	}
	if resp == nil {
		t.Fatalf("nil resp")
	}
}

func TestE2E_UpdateDatabaseRaft_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateRaft", func(_ []byte) (uint16, []byte) {
		info := transport.DatabaseInfo{Name: "db"}
		b, _ := json.Marshal(info)
		return wire.StatusOK, b
	})
	resp, err := tr.UpdateDatabaseRaft(context.Background(), transport.UpdateDatabaseRaftRequest{
		Name: "db", Raft: &transport.DatabaseRaftConfig{ClusterMode: "single"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseRaft: %v", err)
	}
	if resp == nil {
		t.Fatalf("nil resp")
	}
}

func TestE2E_UpdateDatabaseBarrier_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateBarrier", func(_ []byte) (uint16, []byte) {
		info := transport.DatabaseInfo{Name: "db"}
		b, _ := json.Marshal(info)
		return wire.StatusOK, b
	})
	resp, err := tr.UpdateDatabaseBarrier(context.Background(), transport.UpdateDatabaseBarrierRequest{
		Name: "db", Barrier: &transport.DatabaseBarrierConfig{Enabled: true},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseBarrier: %v", err)
	}
	if resp == nil {
		t.Fatalf("nil resp")
	}
}

func TestE2E_UpdateDatabaseConnection_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("db.UpdateConnection", func(_ []byte) (uint16, []byte) {
		info := transport.DatabaseInfo{Name: "db"}
		b, _ := json.Marshal(info)
		return wire.StatusOK, b
	})
	resp, err := tr.UpdateDatabaseConnection(context.Background(), transport.UpdateDatabaseConnectionRequest{
		Name: "db", Connection: &transport.DatabaseConnectionConfig{Transport: "quic", Address: "host:1"},
	})
	if err != nil {
		t.Fatalf("UpdateDatabaseConnection: %v", err)
	}
	if resp == nil {
		t.Fatalf("nil resp")
	}
}

// ---------------------------------------------------------------------------
// Tenant (proto + JSON for barrier methods)
// ---------------------------------------------------------------------------

// TestE2E_CreateTenant_HappyPath's responder decodes the request into gotReq
// on the server's own goroutine; the test used to read gotReq again after
// CreateTenant returned, relying on the round-trip itself to imply a
// synchronization edge, which the race detector does not credit (go-qrdb
// security review B3). A buffered channel hands the decoded request off with
// an explicit, correct edge instead.
func TestE2E_CreateTenant_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	gotReqCh := make(chan *pb.TenantCreateRequest, 1)
	srv.SetResponder("tenant.Create", func(payload []byte) (uint16, []byte) {
		var req pb.TenantCreateRequest
		_ = proto.Unmarshal(payload, &req)
		gotReqCh <- &req
		return wire.StatusOK, mustMarshal(&pb.TenantCreateResponse{
			Tenant: &pb.TenantResponse{Id: "t1", Name: "tenant-1", IsolationType: "isolated"},
			Admin:  &pb.TenantAdminCredential{UserId: 7, Username: "admin", CertPem: "cert", Thumbprint: "thumb-1"},
		})
	})
	resp, err := tr.CreateTenant(context.Background(), &transport.CreateTenantRequest{
		ID: "t1", Name: "tenant-1", IsolationType: transport.TenantIsolationBarrier,
		AdminUsername: "admin", AdminCSRPEM: "csr-pem",
	})
	if err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if resp.Tenant.ID != "t1" {
		t.Fatalf("resp = %+v", resp)
	}
	if resp.Admin.Username != "admin" || resp.Admin.Thumbprint != "thumb-1" {
		t.Fatalf("admin = %+v", resp.Admin)
	}
	gotReq := <-gotReqCh
	if gotReq.GetAdminUsername() != "admin" || gotReq.GetAdminCsrPem() != "csr-pem" {
		t.Fatalf("server received %+v; want adminUsername=admin adminCsrPem=csr-pem", gotReq)
	}
}

func TestE2E_GetTenant_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.Get", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.TenantResponse{Id: "t1", Name: "tenant-1"})
	})
	resp, err := tr.GetTenant(context.Background(), "t1")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if resp.Tenant.ID != "t1" {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestE2E_ListTenants_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.List", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.TenantListResponse{
			Tenants: []*pb.TenantResponse{{Id: "t1"}, {Id: "t2"}},
		})
	})
	resp, err := tr.ListTenants(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListTenants: %v", err)
	}
	if len(resp.Tenants) != 2 {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestE2E_DeleteTenant_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.Delete", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	if err := tr.DeleteTenant(context.Background(), "t1"); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
}

func TestE2E_UpdateTenantQuotas_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.UpdateQuotas", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.TenantResponse{
			Id: "t1", Quotas: &pb.TenantQuotas{MaxDatabases: 10},
		})
	})
	resp, err := tr.UpdateTenantQuotas(context.Background(), &transport.UpdateTenantQuotasRequest{
		TenantID: "t1", Quotas: transport.TenantQuotas{MaxDatabases: 10},
	})
	if err != nil {
		t.Fatalf("UpdateTenantQuotas: %v", err)
	}
	if resp.Tenant.Quotas == nil || resp.Tenant.Quotas.MaxDatabases != 10 {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestE2E_TenantBarrierInit_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.BarrierInitBegin", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte(`{}`)
	})
	srv.SetResponder("tenant.BarrierInitComplete", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	if _, err := tr.TenantBarrierInit(context.Background(), &transport.TenantBarrierInitRequest{
		TenantID: "t1", Threshold: 2, Shares: 3,
	}); err != nil {
		t.Fatalf("TenantBarrierInit: %v", err)
	}
	var sent quicTenantBarrierInitRequest
	if err := json.Unmarshal(srv.LastRequest("tenant.BarrierInitComplete").Payload, &sent); err != nil {
		t.Fatalf("unmarshal complete: %v", err)
	}
	if len(sent.Nonce) != 0 || len(sent.PublicKey) != 0 || len(sent.Signature) != 0 {
		t.Fatalf("complete carried a proof the node did not ask for: %+v", sent)
	}
}

// TestE2E_TenantBarrierInit_ProofBoundToTheQUICConnection is the binding
// check over a real QUIC handshake: the signature complete carries verifies
// against the exporter the SERVER derives for the same connection, so the
// client and server halves agree on the keying material quic-go exports.
func TestE2E_TenantBarrierInit_ProofBoundToTheQUICConnection(t *testing.T) {
	srv, tr := startE2EServer(t)
	nonce := bytes.Repeat([]byte{0x5a}, initproof.NonceSize)
	srv.SetResponder("tenant.BarrierInitBegin", func(_ []byte) (uint16, []byte) {
		out, _ := json.Marshal(quicTenantBarrierInitBeginResponse{Nonce: nonce, Expires: 1})
		return wire.StatusOK, out
	})
	srv.SetResponder("tenant.BarrierInitComplete", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	if _, err := tr.TenantBarrierInit(context.Background(), &transport.TenantBarrierInitRequest{
		TenantID: "t1", Signer: key,
	}); err != nil {
		t.Fatalf("TenantBarrierInit: %v", err)
	}

	var sent quicTenantBarrierInitRequest
	if err := json.Unmarshal(srv.LastRequest("tenant.BarrierInitComplete").Payload, &sent); err != nil {
		t.Fatalf("unmarshal complete: %v", err)
	}
	if !bytes.Equal(sent.Nonce, nonce) {
		t.Fatalf("complete nonce = %x; want begin's %x", sent.Nonce, nonce)
	}
	pub, err := x509.ParsePKIXPublicKey(sent.PublicKey)
	if err != nil {
		t.Fatalf("public key: %v", err)
	}
	exporter, err := initproof.Exporter(srv.tlsState.Load())
	if err != nil {
		t.Fatalf("server exporter: %v", err)
	}
	if !initproof.Verify(pub, "t1", sent.Nonce, exporter, sent.Signature) {
		t.Fatal("the proof does not verify against the server's exporter for this connection")
	}

	// The same key signed t1's epoch-1 statement for the replicas.
	statement, err := barrierinit.Parse(sent.InitStatement)
	if err != nil {
		t.Fatalf("init_statement: %v", err)
	}
	thumbprint, err := user.PublicKeySPKIThumbprint(key.Public())
	if err != nil {
		t.Fatal(err)
	}
	if err := barrierinit.Verify(statement, barrierinit.Anchors{FirstAdmin: thumbprint}); err != nil {
		t.Fatalf("init_statement does not verify against the first admin: %v", err)
	}
}

// TestE2E_TenantBarrierInit_SignerRequired: a node that asks a proof is
// answered with *transport.InitSignerRequiredError, before complete is sent,
// when the caller has no key to prove with.
func TestE2E_TenantBarrierInit_SignerRequired(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.BarrierInitBegin", func(_ []byte) (uint16, []byte) {
		out, _ := json.Marshal(quicTenantBarrierInitBeginResponse{Nonce: []byte("n"), Expires: 1})
		return wire.StatusOK, out
	})

	_, err := tr.TenantBarrierInit(context.Background(), &transport.TenantBarrierInitRequest{TenantID: "t1"})
	var need *transport.InitSignerRequiredError
	if !errors.As(err, &need) {
		t.Fatalf("err = %T (%v); want *transport.InitSignerRequiredError", err, err)
	}
	if srv.LastRequest("tenant.BarrierInitComplete") != nil {
		t.Fatal("complete must not be sent without a proof")
	}
}

func TestE2E_TenantBarrierUnseal_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.BarrierUnseal", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	if err := tr.TenantBarrierUnseal(context.Background(), &transport.TenantBarrierUnsealRequest{
		TenantID: "t1", Key: []byte("k"),
	}); err != nil {
		t.Fatalf("TenantBarrierUnseal: %v", err)
	}
}

func TestE2E_TenantBarrierSeal_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.BarrierSeal", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, nil
	})
	if err := tr.TenantBarrierSeal(context.Background(), &transport.TenantBarrierSealRequest{TenantID: "t1"}); err != nil {
		t.Fatalf("TenantBarrierSeal: %v", err)
	}
}

// servingNodes is a status's serving-node list on the wire, and
// wantServingNodes the list the transport returns.
var (
	servingNodes     = []transport.TenantBarrierNode{{Node: "n1:7000", Endpoints: map[string]string{"rest": "n1:8443"}}, {Node: "n2:7000"}}
	wantServingNodes = servingNodes
)

func TestE2E_TenantBarrierStatus_HappyPath(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.BarrierStatus", func(_ []byte) (uint16, []byte) {
		resp := quicTenantBarrierStatusResponse{
			TenantID: "t1", Sealed: false, Initialized: true, Strategy: "shamir", HardwareBacked: false,
			KeyFingerprint: "0a1b2c",
			Nodes:          servingNodes,
		}
		b, _ := json.Marshal(resp)
		return wire.StatusOK, b
	})
	resp, err := tr.TenantBarrierStatus(context.Background(), &transport.TenantBarrierStatusRequest{TenantID: "t1"})
	if err != nil {
		t.Fatalf("TenantBarrierStatus: %v", err)
	}
	if !resp.Initialized || resp.Strategy != "shamir" || resp.KeyFingerprint != "0a1b2c" || !reflect.DeepEqual(resp.Nodes, wantServingNodes) {
		t.Fatalf("resp = %+v", resp)
	}
}

// TestE2E_TenantBarrierStatus_NodesUnreadable pins the decode of a status
// whose serving-node source failed, from the server's wire key: the client
// must report NodesUnreadable, not a standalone barrier the CLI would act on
// alone.
func TestE2E_TenantBarrierStatus_NodesUnreadable(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.BarrierStatus", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte(`{"tenant_id":"t1","sealed":true,"nodes_unreadable":true}`)
	})
	resp, err := tr.TenantBarrierStatus(context.Background(), &transport.TenantBarrierStatusRequest{TenantID: "t1"})
	if err != nil {
		t.Fatalf("TenantBarrierStatus: %v", err)
	}
	if !resp.NodesUnreadable || len(resp.Nodes) != 0 {
		t.Fatalf("NodesUnreadable = %v, Nodes = %+v; want true and none", resp.NodesUnreadable, resp.Nodes)
	}
}

// keyProviderWire is each outcome of the key provider's last attempt as the
// server puts it on the wire, and the value the transport must return.
var keyProviderWire = []struct {
	wire string
	want transport.TenantBarrierKeyProvider
}{
	{
		wire: `{"outcome":"refused","custody":"owner","attempted_at":"2026-12-17T09:30:00Z"}`,
		want: transport.TenantBarrierKeyProvider{Outcome: "refused", Custody: "owner", AttemptedAt: time.Date(2026, 12, 17, 9, 30, 0, 0, time.UTC)},
	},
	{
		wire: `{"outcome":"unavailable","attempted_at":"2026-12-17T09:31:00Z"}`,
		want: transport.TenantBarrierKeyProvider{Outcome: "unavailable", AttemptedAt: time.Date(2026, 12, 17, 9, 31, 0, 0, time.UTC)},
	},
}

// checkKeyProvider fails unless got reads as want.
func checkKeyProvider(t *testing.T, got *transport.TenantBarrierKeyProvider, want transport.TenantBarrierKeyProvider) {
	t.Helper()
	if got == nil {
		t.Fatalf("KeyProvider = nil, want %+v", want)
	}
	if got.Outcome != want.Outcome || got.Custody != want.Custody || !got.AttemptedAt.Equal(want.AttemptedAt) {
		t.Fatalf("KeyProvider = %+v, want %+v", *got, want)
	}
}

// TestE2E_TenantBarrierStatus_KeyProvider pins that both outcomes of the key
// provider's last attempt decode from the QUIC response as they do on every
// other transport.
func TestE2E_TenantBarrierStatus_KeyProvider(t *testing.T) {
	srv, tr := startE2EServer(t)
	for _, tc := range keyProviderWire {
		body := []byte(`{"tenant_id":"t1","sealed":true,"initialized":true,"key_provider":` + tc.wire + `}`)
		srv.SetResponder("tenant.BarrierStatus", func(_ []byte) (uint16, []byte) {
			return wire.StatusOK, body
		})
		resp, err := tr.TenantBarrierStatus(context.Background(), &transport.TenantBarrierStatusRequest{TenantID: "t1"})
		if err != nil {
			t.Fatalf("%s: %v", tc.want.Outcome, err)
		}
		checkKeyProvider(t, resp.KeyProvider, tc.want)
	}
}
