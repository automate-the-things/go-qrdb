package service

import (
	"context"
	"errors"
	"testing"
)

// A restore request that reached a running node through a transport and
// selects no tenant or database is a full restore, which runs only at boot.
// It is refused before anything is read or written; the same request
// naming a tenant restores that tenant.
func TestStandaloneBackup_OnlineFullRestoreRefusedBeforeAnyWrite(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t)
	svc := newStandaloneService(t, dst, sink)
	_, err = svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Online: true})
	var online *BackupFullRestoreOnlineError
	if !errors.As(err, &online) {
		t.Fatalf("online RestoreBackup without a selection = %v, want *BackupFullRestoreOnlineError", err)
	}
	if len(dumpStore(t, dst.system)) != 0 || len(dst.tenants) != 0 {
		t.Fatal("the refused full restore wrote to the target")
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Online: true, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("online RestoreBackup of one tenant = %v, want nil", err)
	}
	if len(dst.tenants) == 0 {
		t.Fatal("the selected tenant was not restored")
	}
}

// A backup of selected tenants records that in its authenticated manifest,
// and a full restore (the boot path's) refuses it before importing
// anything: it holds part of the node, so it cannot recover the node. A
// restore selecting from it still works.
func TestStandaloneBackup_FullRestoreNeedsAWholeNodeBackup(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	opts := standaloneOpts(t)
	opts.Tenants = []string{"acme"}
	info, err := newStandaloneService(t, src, sink).CreateBackup(ctx, opts)
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}

	dst := newStandaloneNode(t)
	svc := newStandaloneService(t, dst, sink)
	_, err = svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID})
	var scope *BackupNotWholeNodeError
	if !errors.As(err, &scope) {
		t.Fatalf("full RestoreBackup of a tenant backup = %v, want *BackupNotWholeNodeError", err)
	}
	if len(dumpStore(t, dst.system)) != 0 || len(dst.tenants) != 0 {
		t.Fatal("the refused full restore wrote to the target")
	}
	if _, err := svc.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, Tenants: []string{"acme"}}); err != nil {
		t.Fatalf("RestoreBackup of the selected tenant = %v, want nil", err)
	}
}
