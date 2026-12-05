package server

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// TestFencedHost_RefusesProposalsWhileTheFenceIsHeld checks a tenant's
// writers are refused, not queued, while a backup holds the write fence,
// and that a second fence waits for the first and gives up with its ctx.
func TestFencedHost_RefusesProposalsWhileTheFenceIsHeld(t *testing.T) {
	f := &tenantWriteFence{}
	release, err := f.hold(context.Background())
	if err != nil {
		t.Fatalf("hold: %v", err)
	}
	h := fencedHost{tenantID: "acme", fence: f}
	if _, err := h.SyncPropose(context.Background(), 1, nil); !errors.Is(err, ErrTenantBackupInProgress) {
		t.Fatalf("SyncPropose under the fence = %v; want ErrTenantBackupInProgress", err)
	}
	var mode writemode.Mode
	_, err = h.ProposeWithMode(context.Background(), 1, nil, mode)
	var hostErr *TenantHostError
	if !errors.As(err, &hostErr) || hostErr.TenantID != "acme" || !errors.Is(err, ErrTenantBackupInProgress) {
		t.Fatalf("ProposeWithMode under the fence = %v; want a TenantHostError for acme", err)
	}

	gaveUp, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := f.hold(gaveUp); !errors.Is(err, context.Canceled) {
		t.Fatalf("second hold with ctx done = %v; want context.Canceled", err)
	}
	second := make(chan error, 1)
	go func() {
		r, err := f.hold(context.Background())
		if err == nil {
			r()
		}
		second <- err
	}()
	release()
	if err := <-second; err != nil {
		t.Fatalf("second hold after release: %v", err)
	}
}

type listingDatabases struct {
	service.DatabaseServicer
	infos  []database.DatabaseInfo
	err    error
	tenant string
}

func (d *listingDatabases) ListForTenant(ctx context.Context) ([]database.DatabaseInfo, error) {
	d.tenant = tenant.FromContext(ctx)
	return d.infos, d.err
}

func TestSystemDatabaseLister_ListsTheDefaultAndEachDatabaseOnce(t *testing.T) {
	dbs := &listingDatabases{infos: []database.DatabaseInfo{{Name: "orders"}, {Name: tenant.DefaultDatabase}, {Name: "accounts"}, {Name: "orders"}}}
	got, err := SystemDatabaseLister(dbs)(context.Background(), "acme")
	if err != nil {
		t.Fatalf("lister: %v", err)
	}
	want := []string{"accounts", "orders", tenant.DefaultDatabase}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("databases = %v; want %v", got, want)
	}
	if dbs.tenant != "acme" {
		t.Fatalf("listed under tenant %q; want acme", dbs.tenant)
	}

	boom := errors.New("catalog down")
	if _, err := SystemDatabaseLister(&listingDatabases{err: boom})(context.Background(), "acme"); !errors.Is(err, boom) {
		t.Fatalf("lister = %v; want %v", err, boom)
	}
}
