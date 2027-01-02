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

//go:build !integration

package main

import (
	"context"
	"crypto"
	"crypto/x509"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// bootLog records the messages a boot logs, in order.
type bootLog struct {
	mu       sync.Mutex
	messages []string
}

func (l *bootLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *bootLog) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, r.Message)
	return nil
}

func (l *bootLog) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *bootLog) WithGroup(string) slog.Handler { return l }

func (l *bootLog) has(message string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Contains(l.messages, message)
}

// recordBootLog makes a bootLog the default logger for the rest of t.
func recordBootLog(t *testing.T) *bootLog {
	t.Helper()
	log := &bootLog{}
	prev := slog.Default()
	slog.SetDefault(slog.New(log))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return log
}

// bootStep changes a boot between two of its steps. ctx is the one a shutdown
// signal cancels.
type bootStep func(t *testing.T, ctx context.Context, f *startFlags, n *lifecycle.Node)

// shutdownSignal is the bootStep of an operator stopping the daemon there: it
// returns once the signal has cancelled the boot.
func shutdownSignal(t *testing.T, ctx context.Context, _ *startFlags, _ *lifecycle.Node) {
	limit := time.Now().Add(time.Minute)
	if err := signalSelf(syscall.SIGTERM, limit); err != nil {
		t.Errorf("signal the boot: %v", err)
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(time.Until(limit)):
		t.Error("the shutdown signal did not cancel the boot")
	}
}

// withoutClusterCA is the bootStep of a node that holds no cluster CA key, so
// the boot does not wait for one to be stored.
func withoutClusterCA(_ *testing.T, _ context.Context, _ *startFlags, n *lifecycle.Node) {
	n.ClusterCAProv = nil
}

// stoppingKV calls stop when the activated features are listed, which the start
// of the feature gate does.
type stoppingKV struct {
	service.KVServicer
	stop func()
}

func (k *stoppingKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if prefix == featuregate.ActivationPrefix {
		k.stop()
	}
	return k.KVServicer.ListAll(ctx, prefix)
}

// stoppingTenant calls stop when the start order reads the isolation floor.
type stoppingTenant struct {
	tenant.TenantServicer
	stop func()
}

func (s *stoppingTenant) ClusterIsolationPolicy(ctx context.Context) (tenant.ClusterIsolationPolicy, error) {
	s.stop()
	return "", ctx.Err()
}

// unavailableClusterCA is the bootStep of a node whose cluster CA cannot be
// read.
func unavailableClusterCA(_ *testing.T, _ context.Context, _ *startFlags, n *lifecycle.Node) {
	n.ClusterCAProv = cakey.Adapter{
		SignerFunc:      func(context.Context) (crypto.Signer, error) { return nil, errClusterCAUnavailable },
		CertificateFunc: func(context.Context) (*x509.Certificate, error) { return nil, errClusterCAUnavailable },
	}
}

// bootSteps installs the steps to run once the node's services are built and
// once its start order has passed, for the rest of t.
func bootSteps(t *testing.T, f *startFlags, built, ordered []bootStep) {
	t.Helper()
	origBuild, origOrder := buildNodeServices, preBootOrderDone
	t.Cleanup(func() { buildNodeServices, preBootOrderDone = origBuild, origOrder })

	var bootCtx context.Context
	buildNodeServices = func(ctx context.Context, infra lifecycle.Infra) (*lifecycle.Node, error) {
		n, err := origBuild(ctx, infra)
		if err != nil {
			return nil, err
		}
		bootCtx = ctx
		for _, step := range built {
			step(t, ctx, f, n)
		}
		return n, nil
	}
	preBootOrderDone = func(n *lifecycle.Node) {
		for _, step := range ordered {
			step(t, bootCtx, f, n)
		}
	}
}

// runStartToReturn runs runStart on f and returns what it returns, for a start
// that fails right after it began to serve.
func runStartToReturn(t *testing.T, f *startFlags) error {
	t.Helper()
	reserveNoisePort(t, f)
	done := make(chan error, 1)
	go func() { done <- runStart(f) }()
	guardDaemonShutdown(t, done)
	select {
	case err := <-done:
		resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
		return err
	case <-time.After(min(90*time.Second, time.Until(readyDeadline(t)))):
		t.Fatal("runStart serves, want a start that fails")
		return nil
	}
}

// bootFlags is fullStartFlags on a fresh draw of ports and data directory.
func bootFlags(t *testing.T) *startFlags {
	t.Helper()
	p, err := drawDaemonPorts()
	require.NoError(t, err)
	return fullStartFlags(t.TempDir(), p)
}

// standaloneBootFlags is standaloneStartFlags on a fresh draw of ports and
// data directory.
func standaloneBootFlags(t *testing.T) *startFlags {
	t.Helper()
	p, err := drawDaemonPorts()
	require.NoError(t, err)
	return standaloneStartFlags(t.TempDir(), p, "memory")
}

// TestRunStart_ShutdownSignalDuringBoot stops the daemon between two boot
// steps: each of them ends the start as a clean shutdown, with no error, and
// reports the step it stopped in.
func TestRunStart_ShutdownSignalDuringBoot(t *testing.T) {
	tests := []struct {
		name    string
		flags   func(t *testing.T) *startFlags
		built   []bootStep
		ordered []bootStep
		want    string
	}{
		{
			name: "database provisioning",
			flags: func(t *testing.T) *startFlags {
				f := bootFlags(t)
				f.Databases = []qrdbconfig.DatabaseConfig{{Name: "app", Backend: "pebble"}}
				return f
			},
			built: []bootStep{withoutClusterCA, shutdownSignal},
			want:  "database provisioning canceled by shutdown signal",
		},
		{
			name:  "feature gate",
			flags: bootFlags,
			built: []bootStep{withoutClusterCA, func(t *testing.T, ctx context.Context, f *startFlags, n *lifecycle.Node) {
				n.KV = &stoppingKV{KVServicer: n.KV, stop: sync.OnceFunc(func() { shutdownSignal(t, ctx, f, n) })}
			}},
			want: "feature gate start canceled by shutdown signal",
		},
		{
			name: "start order",
			flags: func(t *testing.T) *startFlags {
				fipsStart(t, time.Minute)
				return standaloneBootFlags(t)
			},
			built: []bootStep{withoutClusterCA, func(t *testing.T, ctx context.Context, f *startFlags, n *lifecycle.Node) {
				n.Tenant = &stoppingTenant{TenantServicer: n.Tenant, stop: sync.OnceFunc(func() { shutdownSignal(t, ctx, f, n) })}
			}},
			want: "start order canceled by shutdown signal",
		},
		{
			name:    "user and role stores",
			flags:   bootFlags,
			ordered: []bootStep{shutdownSignal},
			want:    "user/role store bootstrap canceled by shutdown signal",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := recordBootLog(t)
			f := tt.flags(t)
			bootSteps(t, f, tt.built, tt.ordered)
			if err := runStartUntilExit(t, f); err != nil {
				t.Fatalf("runStart = %v, want a clean shutdown", err)
			}
			if !log.has(tt.want) {
				t.Fatalf("the boot did not report %q", tt.want)
			}
		})
	}
}

// errClusterCAUnavailable is what the cluster CA provider of a test returns.
var errClusterCAUnavailable = errors.New("cluster CA unavailable")

// TestRunStart_RefusesAfterBuildingServices covers the steps that refuse the
// start after the node's services are built and before it serves.
func TestRunStart_RefusesAfterBuildingServices(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(t *testing.T, f *startFlags)
		built   []bootStep
		ordered []bootStep
		check   func(t *testing.T, err error)
	}{
		{
			name:  "cluster ca not stored",
			built: []bootStep{unavailableClusterCA},
			check: func(t *testing.T, err error) {
				var target *ClusterCAPersistError
				if !errors.As(err, &target) || !errors.Is(err, errClusterCAUnavailable) {
					t.Fatalf("runStart = %v (%T), want *ClusterCAPersistError", err, err)
				}
			},
		},
		{
			name: "no transaction service",
			ordered: []bootStep{func(_ *testing.T, _ context.Context, _ *startFlags, n *lifecycle.Node) {
				n.Transaction = nil
			}},
			check: func(t *testing.T, err error) {
				var target *AuthBootstrapError
				if !errors.As(err, &target) || target.Step != "boot store adapter" {
					t.Fatalf("runStart = %v (%T), want *AuthBootstrapError at the boot store adapter", err, err)
				}
			},
		},
		{
			name:  "malformed static peers at the ceremony leader check",
			setup: initializeNoneBarrier,
			ordered: []bootStep{func(_ *testing.T, _ context.Context, f *startFlags, _ *lifecycle.Node) {
				f.Raft.Peers = "not-a-peer"
			}},
			check: func(t *testing.T, err error) {
				var target *cluster.PeerParseError
				if !errors.As(err, &target) {
					t.Fatalf("runStart = %v (%T), want *cluster.PeerParseError", err, err)
				}
			},
		},
		{
			name: "abac policy directory is a file",
			setup: func(t *testing.T, f *startFlags) {
				dir := filepath.Join(t.TempDir(), "policies")
				require.NoError(t, os.WriteFile(dir, []byte("not a directory"), 0o600))
				f.Auth.Enabled = qrdbconfig.BoolPtr(true)
				f.Auth.ABAC.Enabled = true
				f.Auth.ABAC.PolicyDir = dir
			},
			check: func(t *testing.T, err error) {
				if !errors.Is(err, syscall.ENOTDIR) {
					t.Fatalf("runStart = %v (%T), want the policy directory refused", err, err)
				}
			},
		},
		{
			name: "replica forwarding timeout",
			setup: func(_ *testing.T, f *startFlags) {
				f.ReplicaForwarding.Enabled = qrdbconfig.BoolPtr(true)
				f.ReplicaForwarding.Timeout = "soon"
			},
			check: func(t *testing.T, err error) {
				var target *qrdbconfig.ValidationError
				if !errors.As(err, &target) || target.Field != "replica_forwarding.timeout" {
					t.Fatalf("runStart = %v (%T), want replica_forwarding.timeout refused", err, err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := bootFlags(t)
			if tt.setup != nil {
				tt.setup(t, f)
			}
			bootSteps(t, f, tt.built, tt.ordered)
			tt.check(t, runStartUntilExit(t, f))
		})
	}
}

// TestRunStart_FailsAfterListening covers the steps that run once the
// listeners are bound: a failure there ends the start and releases the ports.
func TestRunStart_FailsAfterListening(t *testing.T) {
	withoutWatch := func(_ *testing.T, _ context.Context, _ *startFlags, n *lifecycle.Node) { n.Watch = nil }
	tests := []struct {
		name    string
		setup   func(f *startFlags)
		ordered []bootStep
		check   func(t *testing.T, err error)
	}{
		{
			name:  "lease checkpoint interval",
			setup: func(f *startFlags) { f.Lease.CheckpointInterval = "soon" },
			check: func(t *testing.T, err error) {
				require.ErrorContains(t, err, `invalid duration "soon"`)
			},
		},
		{
			name:  "member record without an admin service",
			setup: func(f *startFlags) { f.ReplicaForwarding.Enabled = qrdbconfig.BoolPtr(false) },
			ordered: []bootStep{func(_ *testing.T, _ context.Context, _ *startFlags, n *lifecycle.Node) {
				n.Admin = nil
			}},
			check: func(t *testing.T, err error) {
				var target *embedded.NilServiceError
				if !errors.As(err, &target) || target.Service != "AdminServicer" {
					t.Fatalf("runStart = %v (%T), want the missing admin service refused", err, err)
				}
			},
		},
		{
			name: "dynamic membership without a watch service",
			setup: func(f *startFlags) {
				f.ReplicaForwarding.Enabled = qrdbconfig.BoolPtr(false)
				f.Discovery.DynamicMembership = true
			},
			ordered: []bootStep{withoutWatch},
			check: func(t *testing.T, err error) {
				if err == nil {
					t.Fatal("runStart = nil, want dynamic membership refused")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			serving := servingHook(t)
			f := bootFlags(t)
			tt.setup(f)
			bootSteps(t, f, nil, tt.ordered)
			err := runStartToReturn(t, f)
			tt.check(t, err)
			select {
			case <-serving:
			default:
				t.Fatalf("runStart returned %v before it bound its listeners", err)
			}
			if adminReady(daemonPorts{admin: f.Server.AdminPort})() {
				t.Fatal("the failed start left its admin listener open")
			}
		})
	}
}

// initializeNoneBarrier leaves f's data directory with an initialized none
// barrier, which the next start unseals itself.
func initializeNoneBarrier(t *testing.T, f *startFlags) {
	t.Helper()
	f.Seal = qrdbconfig.SealConfig{Enabled: true, Strategy: string(seal.StrategyNone), RootKeyPath: "seal-root"}
	sub, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	require.NoError(t, sub.SealBarrier.Initialize(context.Background(), seal.Credentials{}))
	require.NoError(t, sub.Close())
}

// TestRunStart_Standalone_SealedNodeAttachesTenantHomes proves a standalone
// node with a seal barrier serves isolated tenants from home stores of its
// own: it does not report them as unavailable.
func TestRunStart_Standalone_SealedNodeAttachesTenantHomes(t *testing.T) {
	log := recordBootLog(t)
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := standaloneStartFlags(t.TempDir(), p, "pebble")
		initializeNoneBarrier(t, f)
		return runStartLaunch(t, f, hookFired(serving))
	})
	if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
		t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
	if !log.has("none barrier unsealed at boot") {
		t.Fatal("the node did not boot over its seal barrier")
	}
	if log.has("isolated tenants' home stores are not available on this node; their requests fail closed") {
		t.Fatal("the node has no home stores for isolated tenants")
	}
}

// TestRunStart_RefusesInvalidClusterSealTiming proves a cluster seal lease
// that does not parse refuses the start of a node with a seal barrier.
func TestRunStart_RefusesInvalidClusterSealTiming(t *testing.T) {
	f := bootFlags(t)
	initializeNoneBarrier(t, f)
	f.Seal.ClusterLease = "soon"
	err := runStartUntilExit(t, f)
	var target *qrdbconfig.ValidationError
	if !errors.As(err, &target) || target.Field != "seal.cluster_lease" {
		t.Fatalf("runStart = %v (%T), want seal.cluster_lease refused", err, err)
	}
}

// TestCheckObjstoreSections_RefusesAnInlineCredential proves a credential
// written into storage.objstore.settings is refused on a node whose own store
// is not an object store.
func TestCheckObjstoreSections_RefusesAnInlineCredential(t *testing.T) {
	f := fullStartFlags(t.TempDir(), daemonPorts{})
	f.Storage.Objstore.Settings = map[string]string{"secret_key": "hunter2"}
	err := checkObjstoreSections(f)
	var target *qrdbconfig.ValidationError
	if !errors.As(err, &target) || target.Field != "storage.objstore.settings" {
		t.Fatalf("checkObjstoreSections = %v (%T), want storage.objstore.settings refused", err, err)
	}
}

// TestStandaloneRaftBackendError_NamesTheSource proves the message names the
// database whose backend is refused, and no database for storage.backend.
func TestStandaloneRaftBackendError_NamesTheSource(t *testing.T) {
	require.ErrorContains(t, &StandaloneRaftBackendError{Database: "app"}, `database "app" backend "raft" requires mode: raft`)
	require.ErrorContains(t, &StandaloneRaftBackendError{}, `cli: database backend "raft" requires mode: raft`)
}
