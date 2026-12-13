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
