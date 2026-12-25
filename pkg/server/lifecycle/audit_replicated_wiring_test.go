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

package lifecycle_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestBuildServices_ReplicatedAuditAlwaysWired asserts every BuildServices
// composition -- even the minimal, seal-disabled embedded-GUI shape -- gets
// a non-nil ReplicatedAudit sink: it degrades gracefully (not entitled)
// before a Tenant servicer exists rather than being omitted outright.
func TestBuildServices_ReplicatedAuditAlwaysWired(t *testing.T) {
	host := newLocalHost()
	defer func() { _ = host.Close() }()

	hub := watch.NewHub()
	defer hub.Close()

	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:     host,
		WatchHub: hub,
		DataDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	if node.ReplicatedAudit == nil {
		t.Fatal("ReplicatedAudit is nil")
	}

	// With no Tenant servicer wired (seal disabled), every tenant degrades
	// to "not entitled": Query answers Total: -1, never an error.
	page, err := node.ReplicatedAudit.Query(context.Background(), audit.Filter{TenantID: "acme"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if page.Total != -1 {
		t.Fatalf("Total = %d, want -1 (not entitled)", page.Total)
	}

	// The logger and the log service's audit route read a tenant's audit
	// instance in one group: an isolated tenant's home group, any other
	// tenant's system shard.
	for id, want := range map[string]uint64{"vault": 40, "disk": 41, "quorum": 42, "shared": shard.ShardKV, "ghost": shard.ShardKV} {
		t.Run(id, func(t *testing.T) { requireOneAuditGroup(t, id, want) })
	}
}

// requireOneAuditGroup checks that a node with home groups attached reads
// tenantID's audit trail in the group want, through the replicated logger and
// through the verifiable-log service alike.
func requireOneAuditGroup(t *testing.T, tenantID string, want uint64) {
	t.Helper()
	local := newLocalHost()
	t.Cleanup(func() { _ = local.Close() })
	host := &shardRecordingHost{AdminHost: local}
	node, _ := buildRoutedIAMNodeOn(t, host)
	node.Tenant = homedTenants{isolation: map[string]tenant.IsolationType{
		"vault":  tenant.IsolationBarrier,
		"disk":   tenant.IsolationVolume,
		"quorum": tenant.IsolationRaft,
		"shared": tenant.IsolationPrefix,
	}}
	node.Database = placingDatabase{}
	if !lifecycle.AttachTenantHomes(node, homeShards{host: host, shards: map[string]uint64{"vault": 40, "disk": 41, "quorum": 42}}) {
		t.Fatal("AttachTenantHomes = false")
	}
	ctx := tenant.WithTenantID(context.Background(), tenantID)

	host.record()
	if _, err := node.ReplicatedAudit.Query(ctx, audit.Filter{TenantID: tenantID}); !errors.Is(err, errReadRecorded) {
		t.Fatalf("Query = %v, want the recorded read", err)
	}
	if got := host.recorded(); !slices.Equal(got, []uint64{want}) {
		t.Fatalf("the audit logger read shards %v, want [%d]", got, want)
	}
	if node.Log == nil {
		return // a build without the verifiable log
	}
	host.record()
	_, err := node.Log.Head(ctx, &service.HeadRequest{LogRef: service.LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog}})
	if !errors.Is(err, errReadRecorded) {
		t.Fatalf("Head(audit) = %v, want the recorded read", err)
	}
	if got := host.recorded(); !slices.Equal(got, []uint64{want}) {
		t.Fatalf("the log service read shards %v, want [%d]", got, want)
	}
}

// errReadRecorded is what a recording shardRecordingHost answers every read
// with.
var errReadRecorded = errors.New("read recorded")

// shardRecordingHost is an AdminHost that, once record is called, notes the
// shard of each read instead of serving it.
type shardRecordingHost struct {
	service.AdminHost
	mu        sync.Mutex
	recording bool
	shards    []uint64
}

func (h *shardRecordingHost) record() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recording, h.shards = true, nil
}

// recorded returns the shards read since record and stops recording.
func (h *shardRecordingHost) recorded() []uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recording = false
	return h.shards
}

func (h *shardRecordingHost) SyncRead(ctx context.Context, shardID uint64, query any) (any, error) {
	h.mu.Lock()
	recording := h.recording
	if recording {
		h.shards = append(h.shards, shardID)
	}
	h.mu.Unlock()
	if recording {
		return nil, errReadRecorded
	}
	return h.AdminHost.SyncRead(ctx, shardID, query)
}

// homedTenants is a tenant service that knows each tenant's isolation and
// entitles every tenant to the replicated trail.
type homedTenants struct {
	tenant.TenantServicer
	isolation map[string]tenant.IsolationType
}

func (h homedTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	isolation, ok := h.isolation[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return &tenant.TenantInfo{ID: id, IsolationType: isolation}, nil
}

func (homedTenants) ReplicatedAuditEnabled(context.Context, string) (bool, error) { return true, nil }

// homeShards is a TenantHomeServices naming each tenant's home shard on host.
type homeShards struct {
	host   service.Host
	shards map[string]uint64
}

func (h homeShards) Services(_ context.Context, tenantID, _ string) (*server.DatabaseServices, error) {
	return &server.DatabaseServices{ShardID: h.shards[tenantID]}, nil
}

func (h homeShards) HomeGroup(_ context.Context, tenantID string) (service.Host, uint64, error) {
	return h.host, h.shards[tenantID], nil
}

func (homeShards) IsShardJoining(uint64) bool { return false }

// placingDatabase is a database service that can place home groups.
type placingDatabase struct{ service.DatabaseServicer }

func (placingDatabase) ProvisionTenantHome(context.Context, string) (*placement.Placement, error) {
	return &placement.Placement{}, nil
}

// TestBuildServices_OperatorAccessTrailReachesNodeLocalTrail pins where an
// operator's access to a tenant's identity records lands for that tenant: a
// tenant that has not opted in to replicated audit reads only the node-local
// trail, so OperatorAccessTrail must write it there as well as to the
// replicated chain.
func TestBuildServices_OperatorAccessTrailReachesNodeLocalTrail(t *testing.T) {
	host := newLocalHost()
	defer func() { _ = host.Close() }()

	hub := watch.NewHub()
	defer hub.Close()

	local := audit.NewRingBuffer(16)
	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:        host,
		WatchHub:    hub,
		DataDir:     t.TempDir(),
		AuditLogger: local,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	defer func() { _ = node.Stop(context.Background()) }()

	if node.OperatorAccessTrail == nil {
		t.Fatal("OperatorAccessTrail is nil")
	}
	// The replicated leg may refuse on this bare host; the node-local leg
	// is written regardless, and the refusal is still returned (fail-closed).
	_ = node.OperatorAccessTrail.Emit(context.Background(), audit.AuditEvent{
		Actor:    "operator",
		TenantID: "acme",
		Action:   "auth.operator_identity_access",
		Outcome:  audit.ResultSuccess,
	})
	page, err := local.Query(context.Background(), audit.Filter{TenantID: "acme", Action: "auth.operator_identity_access"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(page.Events) != 1 {
		t.Fatalf("node-local trail holds %d operator access records for acme, want 1", len(page.Events))
	}
}
