package main

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// statusRefusals are the server's refusal of a barrier status read by a
// caller without tenant_barrier:status, in the form each wire transport's
// client returns it.
func statusRefusals() map[string]error {
	grpcDenied := &transport.RequestError{Method: "TenantBarrierStatus", StatusCode: int(codes.PermissionDenied),
		Err: status.Error(codes.PermissionDenied, "permission denied: tenant_barrier:status")}
	return map[string]error{
		transportGRPC: grpcDenied,
		transportUnix: grpcDenied,
		transportREST: &transport.RequestError{Method: "TenantBarrierStatus", StatusCode: http.StatusForbidden,
			Err: errors.New("forbidden")},
		transportMCP: &transport.RequestError{Method: "tenant_barrier_status", StatusCode: int(mcpwire.CodePermissionDenied),
			Err: errors.New("permission denied: tenant_barrier:status")},
		transportQUIC: &transport.RequestError{Method: "tenant.barrier_status", StatusCode: int(quicwire.StatusPermissionDenied),
			Err: errors.New("permission denied")},
	}
}

// TestTenantBarrierUnseal_UnsealPermissionAloneUnsealsServerNode pins that a
// caller granted tenant_barrier:unseal but not tenant_barrier:status can
// unseal: the status refusal sends the unseal to --server's node (#1576 round
// 20), and the command does not report success: it ends with
// TenantUnsealPartialError, whose exit status is neither 0 nor the generic
// failure's, saying the serving set was not read (#2287 review).
func TestTenantBarrierUnseal_UnsealPermissionAloneUnsealsServerNode(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("credential"))
	for transportType, refusal := range statusRefusals() {
		t.Run(transportType, func(t *testing.T) {
			r := newUnsealRecorder(nil, nil)
			r.svc.barrierStatusFn = func(context.Context, string) (*tenant.TenantBarrierStatus, error) {
				r.statuses++
				return nil, refusal
			}
			out, err := runCLI(tenantRootOver(r.svc)(), context.Background(), "--transport", transportType, "--timeout", "2s",
				"tenant", "barrier-unseal", "--id", "acme", "--key", key)
			var partial *TenantUnsealPartialError
			if !errors.As(err, &partial) || partial.TenantID != "acme" {
				t.Fatalf("barrier-unseal without tenant_barrier:status: err %v, output %q; want *TenantUnsealPartialError for acme", err, out)
			}
			if code, ok := exitCode(err); !ok || code != TenantUnsealPartialExitCode || code == 0 || code == 1 {
				t.Fatalf("exit code %d (%v), want TenantUnsealPartialExitCode, distinct from 0 and 1", code, ok)
			}
			if len(r.unseals) != 1 || string(r.unseals[0]) != "credential" {
				t.Fatalf("unseals %q, output %q; want --server's node unsealed", r.unseals, out)
			}
			if strings.Contains(out, "OK") {
				t.Fatalf("output %q reports success, want no OK for a partial unseal", out)
			}
			if !strings.Contains(err.Error(), unsealWithoutStatusNotice("acme")) {
				t.Fatalf("error %q does not say the serving set was not read", err)
			}
		})
	}
}

// TestTenantBarrierUnseal_StatusFaultStillRefuses pins that only a
// permission refusal of the status read sends the unseal to --server's node:
// an unauthenticated caller, an unreachable node or a deadline still fails
// the command with nothing unsealed.
func TestTenantBarrierUnseal_StatusFaultStillRefuses(t *testing.T) {
	key := base64.StdEncoding.EncodeToString([]byte("credential"))
	faults := map[string]error{
		"grpc unauthenticated": &transport.RequestError{StatusCode: int(codes.Unauthenticated), Err: status.Error(codes.Unauthenticated, "no credential")},
		"grpc deadline":        &transport.RequestError{StatusCode: int(codes.DeadlineExceeded), Err: status.Error(codes.DeadlineExceeded, "deadline")},
		"rest unauthorized":    &transport.RequestError{StatusCode: http.StatusUnauthorized, Err: errors.New("unauthorized")},
		"rest unavailable":     &transport.RequestError{StatusCode: http.StatusServiceUnavailable, Err: errors.New("unavailable")},
		"connection":           &transport.ConnectionError{Address: "n1:7000", Err: errors.New("refused")},
	}
	for name, fault := range faults {
		t.Run(name, func(t *testing.T) {
			r := newUnsealRecorder(nil, nil)
			r.svc.barrierStatusFn = func(context.Context, string) (*tenant.TenantBarrierStatus, error) {
				return nil, fault
			}
			out, err := runCLI(tenantRootOver(r.svc)(), context.Background(), "--transport", transportGRPC, "--timeout", "2s",
				"tenant", "barrier-unseal", "--id", "acme", "--key", key)
			if err == nil || len(r.unseals) != 0 {
				t.Fatalf("status fault %v: err %v, unseals %q, output %q; want the command refused", fault, err, r.unseals, out)
			}
		})
	}
}

// TestQUICStatusPermissionDenied_MatchesTheWire pins the CLI's copy of the
// QUIC permission-denied status to the wire's.
func TestQUICStatusPermissionDenied_MatchesTheWire(t *testing.T) {
	if quicStatusPermissionDenied != int(quicwire.StatusPermissionDenied) {
		t.Fatalf("quicStatusPermissionDenied = %d, wire = %d", quicStatusPermissionDenied, quicwire.StatusPermissionDenied)
	}
}
