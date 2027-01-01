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

package tenant

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// fakeMoveNodes is a MoveReplicaNodeSource double answering nodes or err.
type fakeMoveNodes struct {
	nodes []string
	err   error
	asked []string
}

func (f *fakeMoveNodes) MoveReplicaNodes(_ context.Context, tenantID string) ([]string, error) {
	f.asked = append(f.asked, tenantID)
	return f.nodes, f.err
}

// newMoveVolumeService returns a volume-entitled service holding the volume
// tenant "vtenant".
func newMoveVolumeService(t *testing.T) *TenantService {
	t.Helper()
	svc, _ := newVolumeService(t)
	if _, err := svc.CreateTenant(context.Background(), "vtenant", "Volume Tenant", IsolationVolume, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(volume): %v", err)
	}
	return svc
}

func moveVTenant() volume.MoveTenantRequest {
	return volume.MoveTenantRequest{TenantID: "vtenant", ToPool: "default"}
}

// movingAllocator wraps the real catalog and answers the delete fence as a
// catalog with move's journal (or err from the store) would; with neither
// it delegates to the real catalog's fence.
type movingAllocator struct {
	volume.Allocator
	move *volume.Move
	err  error
}

func (m *movingAllocator) FenceForDelete(ctx context.Context, tenantID string) error {
	if m.err != nil {
		return m.err
	}
	if m.move != nil {
		return &volume.MoveConflictError{TenantID: tenantID, Reason: "tenant delete is refused while a move runs"}
	}
	if f, ok := m.Allocator.(moveFencer); ok {
		return f.FenceForDelete(ctx, tenantID)
	}
	return nil
}

// GetMove answers as a catalog with move's journal, or err, would.
func (m *movingAllocator) GetMove(_ context.Context, tenantID string) (*volume.Move, error) {
	if m.err != nil {
		return nil, m.err
	}
	if m.move == nil {
		return nil, &volume.MoveNotFoundError{TenantID: tenantID}
	}
	return m.move, nil
}

// TestDeleteTenant_RefusedWhileMoving: a delete of a moving tenant returns
// the move conflict before any tombstone or teardown, leaving its metadata,
// data root and barrier intact; once the move is gone the delete proceeds.
func TestDeleteTenant_RefusedWhileMoving(t *testing.T) {
	ctx := context.Background()
	svc, reg := newVolumeService(t)
	if _, err := svc.CreateTenant(ctx, "vtenant", "Volume Tenant", IsolationVolume, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(volume): %v", err)
	}
	wrapped := &movingAllocator{Allocator: svc.volumeAllocator, move: &volume.Move{TenantID: "vtenant"}}
	svc.volumeAllocator = wrapped

	var conflict *volume.MoveConflictError
	if err := svc.DeleteTenant(ctx, "vtenant"); !errors.As(err, &conflict) {
		t.Fatalf("DeleteTenant(moving) = %v, want *volume.MoveConflictError", err)
	}
	if _, err := svc.GetTenant(ctx, "vtenant"); err != nil {
		t.Fatalf("metadata gone after a refused delete: %v", err)
	}
	if _, tombstoned, err := svc.deletedAt(ctx, "vtenant"); err != nil || tombstoned {
		t.Fatalf("tombstoned = %v (%v), want no tombstone", tombstoned, err)
	}
	if _, err := reg.LocalTenantDataRoot(ctx, "vtenant"); err != nil {
		t.Fatalf("data root gone after a refused delete: %v", err)
	}
	if _, err := reg.GetTenant("vtenant"); err != nil {
		t.Fatalf("barrier gone after a refused delete: %v", err)
	}

	// A journal read that fails fails closed.
	wrapped.err = errors.New("journal unreadable")
	if err := svc.DeleteTenant(ctx, "vtenant"); err == nil {
		t.Fatal("DeleteTenant with an unreadable journal succeeded, want it refused")
	}

	wrapped.err, wrapped.move = nil, nil
	if err := svc.DeleteTenant(ctx, "vtenant"); err != nil {
		t.Fatalf("DeleteTenant after the move: %v", err)
	}
}

// racingAdmitAllocator is a movingAllocator whose deletion fence first runs
// admit: a move admitted after deleteTenant's earlier checks and before the
// fence's transaction. The fence then sees the journal and refuses, as
// Catalog.FenceForDelete does in one compare.
type racingAdmitAllocator struct {
	movingAllocator
	admit   func()
	fenced  int
	fenceAt func()
}

func (r *racingAdmitAllocator) FenceForDelete(_ context.Context, tenantID string) error {
	r.fenced++
	if r.fenceAt != nil {
		r.fenceAt()
	}
	if r.admit != nil {
		r.admit()
	}
	if r.move != nil {
		return &volume.MoveConflictError{TenantID: tenantID, Reason: "tenant delete is refused while a move runs"}
	}
	return nil
}

func TestDeleteTenant_RacingAdmitNeverDestroysMovingTenant(t *testing.T) {
	ctx := context.Background()
	svc, reg := newVolumeService(t)
	if _, err := svc.CreateTenant(ctx, "vtenant", "Volume Tenant", IsolationVolume, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(volume): %v", err)
	}
	racing := &racingAdmitAllocator{movingAllocator: movingAllocator{Allocator: svc.volumeAllocator}}
	racing.admit = func() { racing.move = &volume.Move{TenantID: "vtenant", State: volume.MoveStateAdmitted} }
	racing.fenceAt = func() {
		if _, tombstoned, err := svc.deletedAt(ctx, "vtenant"); err != nil || tombstoned {
			t.Errorf("fence ran after the tombstone: tombstoned=%v err=%v", tombstoned, err)
		}
	}
	svc.volumeAllocator = racing

	var conflict *volume.MoveConflictError
	if err := svc.DeleteTenant(ctx, "vtenant"); !errors.As(err, &conflict) {
		t.Fatalf("DeleteTenant racing an admit = %v, want *volume.MoveConflictError", err)
	}
	if racing.fenced != 1 {
		t.Fatalf("fence calls = %d, want 1", racing.fenced)
	}
	if _, err := svc.GetTenant(ctx, "vtenant"); err != nil {
		t.Fatalf("metadata gone under an admitted move: %v", err)
	}
	if _, tombstoned, err := svc.deletedAt(ctx, "vtenant"); err != nil || tombstoned {
		t.Fatalf("tombstoned = %v (%v), want no tombstone", tombstoned, err)
	}
	if _, err := reg.LocalTenantDataRoot(ctx, "vtenant"); err != nil {
		t.Fatalf("data root gone under an admitted move: %v", err)
	}
	if _, err := reg.GetTenant("vtenant"); err != nil {
		t.Fatalf("barrier gone under an admitted move: %v", err)
	}

	// The move ends; the delete fences and completes.
	racing.admit, racing.move = nil, nil
	if err := svc.DeleteTenant(ctx, "vtenant"); err != nil {
		t.Fatalf("DeleteTenant after the move: %v", err)
	}
}

func TestAdmitTenantMove_TenantNotFound(t *testing.T) {
	svc, _ := newVolumeService(t)
	svc.SetMoveReplicaNodeSource(&fakeMoveNodes{nodes: []string{"1"}})
	_, err := svc.AdmitTenantMove(context.Background(), volume.MoveTenantRequest{TenantID: "ghost", ToPool: "default"})
	if !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("err = %v, want ErrTenantNotFound", err)
	}
}

func TestRecordTenantPoolMoved(t *testing.T) {
	ctx := context.Background()
	svc := newMoveVolumeService(t)
	info, err := svc.GetTenant(ctx, "vtenant")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	from := info.VolumePool
	if from == "" || from == "bulk" {
		t.Fatalf("volume tenant pool = %q, want a placed pool other than bulk", from)
	}
	if err := svc.RecordTenantPoolMoved(ctx, "vtenant", from, "bulk"); err != nil {
		t.Fatalf("RecordTenantPoolMoved: %v", err)
	}
	moved, err := svc.GetTenant(ctx, "vtenant")
	if err != nil || moved.VolumePool != "bulk" {
		t.Fatalf("tenant after the move = %+v, %v, want pool bulk", moved, err)
	}
	// Repeating the call is a no-op with no write.
	if err := svc.RecordTenantPoolMoved(ctx, "vtenant", from, "bulk"); err != nil {
		t.Fatalf("repeated RecordTenantPoolMoved: %v", err)
	}
	again, err := svc.GetTenant(ctx, "vtenant")
	if err != nil || !again.UpdatedAt.Equal(moved.UpdatedAt) {
		t.Fatalf("repeated call wrote the record: %v -> %v (%v)", moved.UpdatedAt, again.UpdatedAt, err)
	}
	// A record naming neither pool is refused.
	var conflict *volume.MoveConflictError
	if err := svc.RecordTenantPoolMoved(ctx, "vtenant", "fast", "other"); !errors.As(err, &conflict) {
		t.Fatalf("err = %v, want *volume.MoveConflictError", err)
	}
	if err := svc.RecordTenantPoolMoved(ctx, "ghost", from, "bulk"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("err = %v, want ErrTenantNotFound", err)
	}
}

func TestAdmitTenantMove_PrefixTenantRefused(t *testing.T) {
	svc, _ := newVolumeService(t)
	src := &fakeMoveNodes{nodes: []string{"1"}}
	svc.SetMoveReplicaNodeSource(src)
	if _, err := svc.CreateTenant(context.Background(), "ptenant", "Prefix Tenant", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(prefix): %v", err)
	}
	_, err := svc.AdmitTenantMove(context.Background(), volume.MoveTenantRequest{TenantID: "ptenant", ToPool: "default"})
	var conflict *volume.MoveConflictError
	if !errors.As(err, &conflict) || conflict.TenantID != "ptenant" {
		t.Fatalf("err = %v, want *volume.MoveConflictError for ptenant", err)
	}
	if len(src.asked) != 0 {
		t.Fatal("replica nodes asked for a refused tenant")
	}
}

func TestAdmitTenantMove_NotEntitledToDestination(t *testing.T) {
	svc := newMoveVolumeService(t)
	src := &fakeMoveNodes{nodes: []string{"1"}}
	svc.SetMoveReplicaNodeSource(src)
	req := moveVTenant()
	req.ToPool = "bulk"
	_, err := svc.AdmitTenantMove(context.Background(), req)
	var ent *quota.EntitlementError
	if !errors.As(err, &ent) || ent.Feature != "volume_pool:bulk" {
		t.Fatalf("err = %v, want *quota.EntitlementError for volume_pool:bulk", err)
	}
	if len(src.asked) != 0 {
		t.Fatal("replica nodes asked for an unentitled move")
	}
}

func TestAdmitTenantMove_NoSource(t *testing.T) {
	svc := newMoveVolumeService(t)
	var notImpl *volume.MoveNotImplementedError
	if _, err := svc.AdmitTenantMove(context.Background(), moveVTenant()); !errors.As(err, &notImpl) {
		t.Fatalf("err = %v, want *volume.MoveNotImplementedError", err)
	}
	svc.SetMoveReplicaNodeSource(&fakeMoveNodes{nodes: []string{"1"}})
	svc.SetMoveReplicaNodeSource(nil)
	if _, err := svc.AdmitTenantMove(context.Background(), moveVTenant()); !errors.As(err, &notImpl) {
		t.Fatalf("after unwiring err = %v, want *volume.MoveNotImplementedError", err)
	}
}

func TestAdmitTenantMove_SourceError(t *testing.T) {
	svc := newMoveVolumeService(t)
	boom := errors.New("membership unavailable")
	svc.SetMoveReplicaNodeSource(&fakeMoveNodes{err: boom})
	if _, err := svc.AdmitTenantMove(context.Background(), moveVTenant()); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the source's error", err)
	}
}

func TestAdmitTenantMove_NoReplicaNode(t *testing.T) {
	svc := newMoveVolumeService(t)
	svc.SetMoveReplicaNodeSource(&fakeMoveNodes{})
	var conflict *volume.MoveConflictError
	if _, err := svc.AdmitTenantMove(context.Background(), moveVTenant()); !errors.As(err, &conflict) {
		t.Fatalf("err = %v, want *volume.MoveConflictError", err)
	}
}

func TestAdmitTenantMove_VolumeTenantAdmitted(t *testing.T) {
	svc := newMoveVolumeService(t)
	src := &fakeMoveNodes{nodes: []string{"1", "2", "3"}}
	svc.SetMoveReplicaNodeSource(src)
	nodes, err := svc.AdmitTenantMove(context.Background(), moveVTenant())
	if err != nil {
		t.Fatalf("AdmitTenantMove: %v", err)
	}
	if !reflect.DeepEqual(nodes, []string{"1", "2", "3"}) {
		t.Fatalf("nodes = %v, want [1 2 3]", nodes)
	}
	if !reflect.DeepEqual(src.asked, []string{"vtenant"}) {
		t.Fatalf("source asked for %v, want [vtenant]", src.asked)
	}
}

func TestAdmitTenantMove_RaftTenantAdmitted(t *testing.T) {
	svc, _ := newRaftService(t)
	if _, err := svc.CreateTenant(context.Background(), "rtenant", "Raft Tenant", IsolationRaft, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(raft): %v", err)
	}
	svc.SetMoveReplicaNodeSource(&fakeMoveNodes{nodes: []string{"7"}})
	nodes, err := svc.AdmitTenantMove(context.Background(), volume.MoveTenantRequest{TenantID: "rtenant", ToPool: "default"})
	if err != nil {
		t.Fatalf("AdmitTenantMove: %v", err)
	}
	if !reflect.DeepEqual(nodes, []string{"7"}) {
		t.Fatalf("nodes = %v, want [7]", nodes)
	}
}
