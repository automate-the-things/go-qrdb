//go:build integration

package integration_test

// TestReserve_ThreeNodesOneUnit proves the reservations of a layer above
// go-qrdb (tenant.Reservations) over the replicated system store of three
// embedded nodes. An embedding program declares no dimension through the SDK
// yet, so each node's reservations are opened on that node's own KV service.
//
//   - Three members reserve the one unit of a tenant at once: exactly one has
//     it, and the others are refused by the limit. Another member commits it
//     and a third releases it, and the unit can be taken again.
//   - A create that stops after it reserved takes none: the members settle it
//     by the layer's answer, and another member has the unit.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// retryTenantStore calls f until it answers something else than a failed store
// call, which a group that is electing its leader gives.
func retryTenantStore(f func() error) error {
	var err error
	pollUntil(trustedDomainWindow, 250*time.Millisecond, func() bool {
		err = f()
		var failed *tenant.StoreError
		return !errors.As(err, &failed)
	})
	return err
}

func TestReserve_ThreeNodesOneUnit(t *testing.T) {
	const tenantID = "one-unit"
	ctx := t.Context()
	logger := slog.New(slog.DiscardHandler)
	nodes := startTrustedDomainNodes(t)
	members := make([]*tenant.Reservations, len(nodes))
	for i, n := range nodes {
		dimensions := quota.NewRegistry(false)
		if err := dimensions.Register("quicbaas", quota.Dimension{Name: "quicbaas.units", Unit: "units", Kind: quota.DimensionQuota, Default: 1}); err != nil {
			t.Fatalf("Register: %v", err)
		}
		svc, err := tenant.NewKVTenantService(lifecycle.NewKVStoreAdapter(n.Services().KV), logger)
		if err != nil {
			t.Fatalf("node %d: NewKVTenantService: %v", i+1, err)
		}
		svc.(tenant.PlanRecordWiring).SetPlanRecord(dimensions, nil)
		if members[i], err = tenant.NewReservations(svc, logger); err != nil {
			t.Fatalf("node %d: NewReservations: %v", i+1, err)
		}
	}
	if err := retryTenantStore(func() error {
		_, err := nodes[0].Services().Tenant.CreateTenant(ctx, tenantID, "One unit", tenant.IsolationPrefix, tenanttest.FirstAdmin())
		if errors.Is(err, tenant.ErrTenantAlreadyExists) {
			return nil
		}
		return err
	}); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	reserve := func(member int, id string, within time.Duration) error {
		return retryTenantStore(func() error {
			return members[member].Reserve(ctx, tenantID, tenant.ReservationHolder{Kind: "quicbaas.unit", ID: id},
				map[string]int64{"quicbaas.units": 1}, within)
		})
	}

	for round := range 20 {
		unitID := func(member int) string { return fmt.Sprintf("unit-%d-%d", round, member+1) }
		errs := make([]error, len(members))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range members {
			wg.Go(func() {
				<-start
				errs[i] = reserve(i, unitID(i), time.Hour)
			})
		}
		close(start)
		wg.Wait()
		winner := -1
		for i, err := range errs {
			var exceeded *tenant.QuotaExceededError
			switch {
			case err == nil && winner < 0:
				winner = i
			case err == nil:
				t.Fatalf("round %d: nodes %d and %d both have the unit", round, winner+1, i+1)
			case !errors.As(err, &exceeded) || exceeded.Resource != "quicbaas.units":
				t.Fatalf("round %d: the refusal on node %d is %v", round, i+1, err)
			}
		}
		if winner < 0 {
			t.Fatalf("round %d: nobody has the unit: %v", round, errs)
		}

		holder := tenant.ReservationHolder{Kind: "quicbaas.unit", ID: unitID(winner)}
		second, third := (winner+1)%len(members), (winner+2)%len(members)
		if err := retryTenantStore(func() error { return members[second].Commit(ctx, tenantID, holder) }); err != nil {
			t.Fatalf("round %d: Commit on node %d: %v", round, second+1, err)
		}
		var exceeded *tenant.QuotaExceededError
		if err := reserve(third, "one-more", time.Hour); !errors.As(err, &exceeded) {
			t.Fatalf("round %d: Reserve beside the committed unit = %v, want the limit exceeded", round, err)
		}
		if err := retryTenantStore(func() error { return members[third].Release(ctx, tenantID, holder) }); err != nil {
			t.Fatalf("round %d: Release on node %d: %v", round, third+1, err)
		}
	}

	if err := reserve(0, "stopped", time.Second); err != nil {
		t.Fatalf("Reserve of the create that stops: %v", err)
	}
	sweep, stop := context.WithCancel(ctx)
	var sweeps sync.WaitGroup
	defer sweeps.Wait()
	defer stop()
	for _, member := range members[1:] {
		if err := member.RegisterExists("quicbaas", func(context.Context, string, tenant.ReservationHolder) (bool, error) { return false, nil }); err != nil {
			t.Fatalf("RegisterExists: %v", err)
		}
		sweeps.Go(func() { member.Run(sweep, 250*time.Millisecond) })
	}
	var err error
	if !pollUntil(trustedDomainWindow, 250*time.Millisecond, func() bool {
		err = reserve(2, "next", time.Hour)
		return err == nil
	}) {
		t.Fatalf("the unit of the stopped create was not given back: %v", err)
	}
	var lapsed *tenant.ReservationLapsedError
	if err := retryTenantStore(func() error {
		return members[0].Commit(ctx, tenantID, tenant.ReservationHolder{Kind: "quicbaas.unit", ID: "stopped"})
	}); !errors.As(err, &lapsed) {
		t.Errorf("Commit of the create that stopped = %v, want *tenant.ReservationLapsedError", err)
	}
}
