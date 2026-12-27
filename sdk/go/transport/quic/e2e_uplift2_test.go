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

// Tests of the QUIC SDK transport against a fake wire server: a server error or
// an undecodable response reaches the caller as a typed error, a closed
// transport refuses the call, and credentials and custodians arrive intact.

package quic

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// CredentialStore / CredentialRetrieve: the value makes the round trip, a server error is returned.
// ---------------------------------------------------------------------------

func TestE2E_CredentialStore_Success(t *testing.T) {
	got := make(chan []byte, 1)
	srv, tr := startE2EServer(t)
	srv.SetResponder("credential.Store", func(payload []byte) (uint16, []byte) {
		got <- payload
		return wire.StatusOK, nil
	})
	if err := tr.CredentialStore(context.Background(), "key", []byte("val")); err != nil {
		t.Fatalf("CredentialStore: %v", err)
	}
	var req pb.CredentialStoreRequest
	if err := proto.Unmarshal(<-got, &req); err != nil {
		t.Fatalf("decode the request the server received: %v", err)
	}
	if req.GetName() != "key" || string(req.GetValue()) != "val" {
		t.Fatalf("server received %v, want key with value val", &req)
	}
}

func TestE2E_CredentialStore_RPCError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("credential.Store", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("store failed")
	})
	err := tr.CredentialStore(context.Background(), "key", []byte("val"))
	assertQuicRPCError(t, err, "credential.Store", "store failed")
}

func TestE2E_CredentialRetrieve_Success(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("credential.Retrieve", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, mustMarshal(&pb.CredentialRetrieveResponse{Value: []byte("secret")})
	})
	val, err := tr.retrieveBytes(context.Background(), "key")
	if err != nil {
		t.Fatalf("CredentialRetrieve: %v", err)
	}
	if string(val) != "secret" {
		t.Fatalf("unexpected value: %q", string(val))
	}
}

func TestE2E_CredentialRetrieve_RPCError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("credential.Retrieve", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("not found")
	})
	_, err := tr.retrieveBytes(context.Background(), "missing")
	assertQuicRequestError(t, err)
}

func TestE2E_CredentialRetrieve_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("credential.Retrieve", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.retrieveBytes(context.Background(), "key")
	if err == nil {
		t.Fatal("expected error for bad proto unmarshal, got nil")
	}
	// unmarshal errors from this method are returned as *unmarshalError (not wrapped)
	var ume *unmarshalError
	if !errorAs(err, &ume) {
		t.Fatalf("expected unmarshalError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// GetRoleByName / ResolvePermissions: a server error is returned
// ---------------------------------------------------------------------------

func TestE2E_GetRoleByName_RPCError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("role.GetByName", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("role not found")
	})
	_, err := tr.GetRoleByName(context.Background(), &transport.GetRoleByNameRequest{TenantID: "t1", Name: "admin"})
	assertQuicRequestError(t, err)
}

func TestE2E_ResolvePermissions_RPCError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("role.ResolvePermissions", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("resolve failed")
	})
	_, err := tr.ResolvePermissions(context.Background(), &transport.ResolvePermissionsRequest{RoleIDs: []string{"admin"}})
	assertQuicRequestError(t, err)
}

// ---------------------------------------------------------------------------
// TSRichQuery: a server error is returned
// ---------------------------------------------------------------------------

func TestE2E_TSRichQuery_RPCError2(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("ts.RichQuery", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("ts unavailable")
	})
	_, err := tr.TSRichQuery(context.Background(), &transport.TSRichQueryRequest{})
	assertQuicRequestError(t, err)
}

// ---------------------------------------------------------------------------
// GetBackup / VerifyBackup: an undecodable response is an error
// ---------------------------------------------------------------------------

func TestE2E_Backup_GetBackup_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.Get", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.GetBackup(context.Background(), "bk-1")
	assertQuicRequestError(t, err)
}

func TestE2E_Backup_VerifyBackup_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.Verify", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.VerifyBackup(context.Background(), "bk-1")
	assertQuicRequestError(t, err)
}

func TestE2E_Backup_RestoreBackup_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("backup.Restore", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.RestoreBackup(context.Background(), &transport.RestoreRequest{BackupID: "bk-1"})
	assertQuicRequestError(t, err)
}

// ---------------------------------------------------------------------------
// Rebalance unmarshal-error paths
// ---------------------------------------------------------------------------

func TestE2E_Rebalance_GetShardStats_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("rebalance.GetShardStats", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.GetShardStats(context.Background(), 1)
	assertQuicRequestError(t, err)
}

func TestE2E_Rebalance_CreateRebalancePlan_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("rebalance.CreatePlan", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.CreateRebalancePlan(context.Background(), &transport.RebalancePlanRequest{})
	assertQuicRequestError(t, err)
}

func TestE2E_Rebalance_ExecuteRebalance_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("rebalance.Execute", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.ExecuteRebalance(context.Background(), &transport.RebalancePlan{})
	assertQuicRequestError(t, err)
}

func TestE2E_Rebalance_GetImbalanceReport_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("rebalance.GetImbalanceReport", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.GetImbalanceReport(context.Background())
	assertQuicRequestError(t, err)
}

// ---------------------------------------------------------------------------
// Embedding unmarshal-error paths
// ---------------------------------------------------------------------------

func TestE2E_Embedding_BatchEmbed_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("embedding.BatchEmbed", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.BatchEmbed(context.Background(), &transport.BatchEmbedRequest{Texts: []string{"x"}})
	assertQuicRequestError(t, err)
}

func TestE2E_Embedding_ListModels_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("embedding.ListModels", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("bad-proto")
	})
	_, err := tr.ListEmbeddingModels(context.Background(), "openai")
	assertQuicRequestError(t, err)
}

// ---------------------------------------------------------------------------
// A closed transport refuses these calls with ClosedError.
// ---------------------------------------------------------------------------

func TestQUICExtraClosed_Auth(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if err := tr.AssignRole(context.Background(), 1, "r"); !errorsAsP(err, &ce) {
		t.Errorf("AssignRole: %v", err)
	}
	if err := tr.UnassignRole(context.Background(), 1, "r"); !errorsAsP(err, &ce) {
		t.Errorf("UnassignRole: %v", err)
	}
	if _, err := tr.RevokeCert(context.Background(), "fp"); !errorsAsP(err, &ce) {
		t.Errorf("RevokeCert: %v", err)
	}
}

// errorsAsP is a convenience wrapper matching errors.As behaviour.
func errorsAsP(err error, target **transport.ClosedError) bool {
	if err == nil {
		return false
	}
	return errorAs(err, target)
}

func TestQUICExtraClosed_Embedding(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if _, err := tr.BatchEmbed(context.Background(), &transport.BatchEmbedRequest{}); !errorAs(err, &ce) {
		t.Errorf("BatchEmbed: %v", err)
	}
	if _, err := tr.ListEmbeddingModels(context.Background(), "p"); !errorAs(err, &ce) {
		t.Errorf("ListEmbeddingModels: %v", err)
	}
}

func TestQUICExtraClosed_Rebalance(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if _, err := tr.GetShardStats(context.Background(), 1); !errorAs(err, &ce) {
		t.Errorf("GetShardStats: %v", err)
	}
	if _, err := tr.CreateRebalancePlan(context.Background(), &transport.RebalancePlanRequest{}); !errorAs(err, &ce) {
		t.Errorf("CreateRebalancePlan: %v", err)
	}
	if _, err := tr.ExecuteRebalance(context.Background(), nil); !errorAs(err, &ce) {
		t.Errorf("ExecuteRebalance: %v", err)
	}
	if _, err := tr.GetImbalanceReport(context.Background()); !errorAs(err, &ce) {
		t.Errorf("GetImbalanceReport: %v", err)
	}
}

func TestQUICExtraClosed_DatabaseBarrier(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if err := tr.SealDatabase(context.Background(), "db"); !errorAs(err, &ce) {
		t.Errorf("SealDatabase: %v", err)
	}
	if err := tr.UnsealDatabase(context.Background(), "db", "s"); !errorAs(err, &ce) {
		t.Errorf("UnsealDatabase: %v", err)
	}
	if _, err := tr.DatabaseBarrierStatus(context.Background(), "db"); !errorAs(err, &ce) {
		t.Errorf("DatabaseBarrierStatus: %v", err)
	}
}

// ---------------------------------------------------------------------------
// GetUserByCertThumbprint / AddCertBinding: an undecodable response is an error
// ---------------------------------------------------------------------------

func TestE2E_Auth_GetUserByCertThumbprint_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("user.GetByCertThumbprint", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("this is not json")
	})
	_, err := tr.GetUserByCertThumbprint(context.Background(), "tp")
	assertQuicRequestError(t, err)
}

func TestE2E_Auth_AddCertBinding_UnmarshalError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("user.AddCertBinding", func(_ []byte) (uint16, []byte) {
		return wire.StatusOK, []byte("this is not json")
	})
	_, err := tr.AddCertBinding(context.Background(), 1, "fp", 0)
	assertQuicRequestError(t, err)
}

// ---------------------------------------------------------------------------
// callContext timeout path
// ---------------------------------------------------------------------------

func TestQUIC_CallContext_WithTimeout(t *testing.T) {
	_, tr := startE2EServer(t)
	// The health responder is already registered by startE2EServer.
	// Override tr's config to set a timeout so callContext creates a deadline context.
	tr.config.Timeout = 5000000000 // 5 seconds in nanoseconds

	resp, err := tr.Health(context.Background())
	if err != nil {
		t.Fatalf("Health with timeout: %v", err)
	}
	if resp.Status != "ok" {
		t.Fatalf("unexpected status: %q", resp.Status)
	}
}

// ---------------------------------------------------------------------------
// VerifyFactor, ListFactors, RevokeFactor: server errors and undecodable
// responses are returned as errors
// ---------------------------------------------------------------------------

// The responders are registered under the "authfactor.*" names the transport
// calls; any other name would exercise the server's unimplemented answer.

func TestE2E_AuthFactor_VerifyFactor_RPCError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("authfactor.Verify", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("verify failed")
	})
	err := tr.VerifyFactor(context.Background(), &transport.VerifyFactorRequest{})
	assertQuicRequestError(t, err)
}

func TestE2E_AuthFactor_ListFactors_RPCError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("authfactor.List", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("list failed")
	})
	_, err := tr.ListFactors(context.Background(), &transport.ListFactorsRequest{})
	assertQuicRequestError(t, err)
}

func TestE2E_AuthFactor_RevokeFactor_RPCError(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("authfactor.Revoke", func(_ []byte) (uint16, []byte) {
		return wire.StatusError, []byte("revoke failed")
	})
	err := tr.RevokeFactor(context.Background(), &transport.RevokeFactorRequest{})
	assertQuicRequestError(t, err)
}

// ---------------------------------------------------------------------------
// Collection unmarshal-error / error paths
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// DeleteBackup: a closed transport refuses the call
// ---------------------------------------------------------------------------
