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

package server

import (
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// coordinationServices is a database bundle carrying every engine the
// coordination families resolve through. The servicers hold no host: the
// test asserts what the registry RESOLVES, never calls through them.
func coordinationServices(t *testing.T) *DatabaseServices {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	return &DatabaseServices{
		Name:        "system",
		KV:          service.NewKVService(nil, 1),
		MVCC:        service.NewMVCCKVService(nil, 1),
		Lease:       service.NewLeaseService(nil, 1),
		Watch:       service.NewWatchService(hub),
		Transaction: service.NewTransactionService(nil, 1),
	}
}

// TestStandaloneMode_RefusesRebalance: a standalone server's transports get a
// rebalance service that refuses with the remedy, whether or not the composer
// passed one; a raft server keeps the composer's, and has none without it.
func TestStandaloneMode_RefusesRebalance(t *testing.T) {
	composed := service.NewRebalanceService(nil)
	for name, opts := range map[string][]ServerOption{
		"no service passed": {WithStandaloneMode()},
		"service passed":    {WithStandaloneMode(), WithRebalanceService(composed)},
	} {
		t.Run(name, func(t *testing.T) {
			srv := New(testConfig(t, false, false), nil, nil, opts...)
			_, err := srv.opts.rebalanceSvc.GetImbalanceReport(t.Context())
			var refusal *service.CapabilityUnsupportedError
			if !errors.As(err, &refusal) || !strings.Contains(err.Error(), StandaloneModeHint) {
				t.Fatalf("err = %T %v, want *service.CapabilityUnsupportedError naming %q", err, err, StandaloneModeHint)
			}
		})
	}

	if got := New(testConfig(t, false, false), nil, nil).opts.rebalanceSvc; got != nil {
		t.Errorf("raft mode without a rebalance service holds %T, want none", got)
	}
	if got := New(testConfig(t, false, false), nil, nil, WithRebalanceService(composed)).opts.rebalanceSvc; got != composed {
		t.Errorf("raft mode holds %T, want the composer's service", got)
	}
}

// TestStandaloneMode_ServesTheCoordinationFamilies pins go-qrdb#582's
// reversal: a standalone server's transports resolve MVCC, watch, lease and
// lock through the same registry raft mode uses. Under the old gate every one
// of these four answered "requires mode: raft" on every transport.
func TestStandaloneMode_ServesTheCoordinationFamilies(t *testing.T) {
	for _, mode := range []struct {
		name string
		opts []ServerOption
	}{
		{"raft", nil},
		{"standalone", []ServerOption{WithStandaloneMode()}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			dbRegistry := NewDatabaseServiceRegistry("system")
			dbRegistry.Register("system", coordinationServices(t))
			srv := New(testConfig(t, false, false), nil, nil, append([]ServerOption{WithDatabaseServiceRegistry(dbRegistry)}, mode.opts...)...)
			reg := srv.ServiceRegistry()

			calls := map[string]func() error{
				"mvcc":  func() error { _, err := reg.MVCCService("system", "system"); return err },
				"watch": func() error { _, err := reg.WatchService("system", "system"); return err },
				"lease": func() error { _, err := reg.LeaseService("system", "system"); return err },
				"lock":  func() error { _, err := reg.LockService("system", "system"); return err },
			}
			for family, call := range calls {
				if err := call(); err != nil {
					t.Errorf("%s: %s resolution refused: %v", mode.name, family, err)
				}
			}
		})
	}
}

// TestStandaloneMode_EtcdRefusalIsUnimplementedOnEveryClassifier: the etcd
// compatibility listener stays raft-only, and its refusal is the
// service-layer error every transport maps to "this node cannot do that"
// (go-qrdb#473), with the remedy text intact.
func TestStandaloneMode_EtcdRefusalIsUnimplementedOnEveryClassifier(t *testing.T) {
	err := notImplemented("etcd", StandaloneModeHint)
	if got := grpcapi.ServiceErrorCode(err); got != codes.Unimplemented {
		t.Fatalf("shared classifier answers %s for the standalone refusal, want Unimplemented", got)
	}
	if !strings.Contains(err.Error(), StandaloneModeHint) {
		t.Fatalf("the hint %q did not survive: %q", StandaloneModeHint, err.Error())
	}
	// Since go-qrdb#557 every transport classifies through pkg/api/errclass,
	// and the REST type declares its own class there, so even a reintroduced
	// REST-typed refusal reaches a gRPC caller as Unimplemented.
	if got := grpcapi.ServiceErrorCode(&rest.ServiceNotImplementedError{Service: "etcd", Hint: StandaloneModeHint}); got != codes.Unimplemented {
		t.Fatalf("the shared classifier answers %s for the REST refusal type, want Unimplemented", got)
	}
}

// TestNotImplemented_MessageNamesServiceAndHint pins the refusal text.
func TestNotImplemented_MessageNamesServiceAndHint(t *testing.T) {
	if got := notImplemented("lock", "").Error(); !strings.Contains(got, "lock: not implemented on this server") || strings.Contains(got, StandaloneModeHint) {
		t.Fatalf("unhinted refusal = %q", got)
	}
	if got := notImplemented("etcd", StandaloneModeHint).Error(); !strings.HasSuffix(got, ": "+StandaloneModeHint) {
		t.Fatalf("hinted refusal = %q", got)
	}
}
