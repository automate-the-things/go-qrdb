package server

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// TestTenantHostRegistry_FenceWritesHoldsEveryTenantWriter holds the tenant
// write fence and checks both tenant write paths: the tenant Host's
// proposals and the standalone home admission refuse with
// ErrTenantBackupInProgress, the shard snapshot taken under the fence is
// the cut the fence froze, and both paths write again once it is released.
func TestTenantHostRegistry_FenceWritesHoldsEveryTenantWriter(t *testing.T) {
	reg := newVolumePooledRegistry(t)
	registerVolumeTenant(t, reg, "acme")
	ctx := context.Background()
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = hostReg.CloseAll() })

	svc, err := hostReg.Services(ctx, "acme")
	if err != nil {
		t.Fatalf("Services acme: %v", err)
	}
	if err := svc.KV.Put(ctx, "k", []byte("before")); err != nil {
		t.Fatalf("KV.Put before the fence: %v", err)
	}

	release, err := hostReg.FenceWrites(ctx)
	if err != nil {
		t.Fatalf("FenceWrites: %v", err)
	}
	if err := svc.KV.Put(ctx, "k", []byte("during")); !errors.Is(err, ErrTenantBackupInProgress) {
		t.Fatalf("KV.Put under the fence = %v; want ErrTenantBackupInProgress", err)
	}
	if _, err := hostReg.AdmitHome("acme"); !errors.Is(err, ErrTenantBackupInProgress) {
		t.Fatalf("AdmitHome under the fence = %v; want ErrTenantBackupInProgress", err)
	}
	fenced, err := NewTenantShardUnit(hostReg, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("ExportSnapshot under the fence: %v", err)
	}
	again, err := NewTenantShardUnit(hostReg, "acme").ExportSnapshot(ctx)
	if err != nil {
		t.Fatalf("second ExportSnapshot under the fence: %v", err)
	}
	if !bytes.Equal(fenced, again) {
		t.Fatal("two snapshots under one fence differ; want one frozen cut")
	}
	release()

	if err := svc.KV.Put(ctx, "k", []byte("after")); err != nil {
		t.Fatalf("KV.Put after release: %v", err)
	}
	done, err := hostReg.AdmitHome("acme")
	if err != nil {
		t.Fatalf("AdmitHome after release: %v", err)
	}
	done()
	if got, err := getWhenReadable(ctx, t, svc.KV.Get, "k"); err != nil || string(got) != "after" {
		t.Fatalf("KV.Get after release = %q, %v; want after", got, err)
	}
}

// TestTenantHostRegistry_FenceWritesDrainsAdmittedWrites takes the fence
// while a home operation is in flight: it does not hold until that
// operation ends, and a fence that gives up leaves writes admitted.
func TestTenantHostRegistry_FenceWritesDrainsAdmittedWrites(t *testing.T) {
	hostReg := NewTenantHostRegistry(nil, nil, volTestLogger())
	inflight, err := hostReg.AdmitHome("acme")
	if err != nil {
		t.Fatalf("AdmitHome: %v", err)
	}
	gaveUp, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := hostReg.FenceWrites(gaveUp); !errors.Is(err, context.Canceled) {
		t.Fatalf("FenceWrites with a write in flight and ctx done = %v; want context.Canceled", err)
	}
	other, err := hostReg.AdmitHome("other")
	if err != nil {
		t.Fatalf("AdmitHome after a fence gave up = %v; want admitted", err)
	}
	other()

	held := make(chan func(), 1)
	go func() {
		release, err := hostReg.FenceWrites(context.Background())
		if err != nil {
			t.Errorf("FenceWrites: %v", err)
			close(held)
			return
		}
		held <- release
	}()
	inflight()
	release, ok := <-held
	if !ok {
		t.FailNow()
	}
	if _, err := hostReg.AdmitHome("acme"); !errors.Is(err, ErrTenantBackupInProgress) {
		t.Fatalf("AdmitHome under the drained fence = %v; want ErrTenantBackupInProgress", err)
	}
	release()
	release()
	if _, err := hostReg.AdmitHome("acme"); err != nil {
		t.Fatalf("AdmitHome after release: %v", err)
	}
}

// TestTenantHostRegistry_FenceWritesNilRegistry fences nothing.
func TestTenantHostRegistry_FenceWritesNilRegistry(t *testing.T) {
	var r *TenantHostRegistry
	release, err := r.FenceWrites(context.Background())
	if err != nil {
		t.Fatalf("nil FenceWrites: %v", err)
	}
	release()
}
