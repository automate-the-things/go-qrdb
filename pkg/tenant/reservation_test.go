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
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/retry"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// countedContainers is the count of a layer's containers: a number, or an
// error for an answer it cannot give.
type countedContainers struct {
	n    atomic.Int64
	fail atomic.Bool
	// before, when set, runs at the start of every count.
	before func()
}

var errNoAnswer = errors.New("the layer's store cannot be read")

func (c *countedContainers) count(context.Context, string) (int64, error) {
	if c.before != nil {
		c.before()
	}
	if c.fail.Load() {
		return 0, errNoAnswer
	}
	return c.n.Load(), nil
}

// syncKVStore is a memKVStore that more than one goroutine may read and swap.
type syncKVStore struct {
	mu sync.Mutex
	*memKVStore
}

func (s *syncKVStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.memKVStore.Get(ctx, key)
}

func (s *syncKVStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.memKVStore.CompareAndSwap(ctx, key, expected, next)
}

// reservationCluster is two members over one store, with the tenant acme.
type reservationCluster struct {
	a, b       *Reservations
	svc        planService
	containers *countedContainers
}

// eachReservationCluster runs test on a cluster of each tenant service. The
// dimensions are quicbaas.units and xkms.keys, whose use is stored on the
// record, and quicbaas.containers, which is counted. None has a default.
func eachReservationCluster(t *testing.T, test func(t *testing.T, c *reservationCluster)) {
	t.Helper()
	type build func(t *testing.T) func() planService
	for name, build := range map[string]build{
		"barrier": func(t *testing.T) func() planService {
			store, registry := seal.NewMemoryBackend(), newTestBarrierRegistry(t)
			return func() planService {
				svc, err := NewTenantService(store, registry, testLogger())
				if err != nil {
					t.Fatalf("NewTenantService: %v", err)
				}
				return svc
			}
		},
		"kv": func(t *testing.T) func() planService {
			store := &syncKVStore{memKVStore: newMemKVStore()}
			return func() planService {
				svc, err := NewKVTenantService(store, testLogger())
				if err != nil {
					t.Fatalf("NewKVTenantService: %v", err)
				}
				return svc.(*kvTenantService)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := &reservationCluster{containers: &countedContainers{}}
			service := build(t)
			member := func() (planService, *Reservations) {
				dimensions := quota.NewRegistry(false)
				if err := errors.Join(
					dimensions.Register("quicbaas",
						quota.Dimension{Name: "quicbaas.units", Kind: quota.DimensionQuota, Unit: "units"},
						quota.Dimension{Name: "quicbaas.containers", Kind: quota.DimensionQuota, Unit: "containers", Count: c.containers.count}),
					dimensions.Register("xkms",
						quota.Dimension{Name: "xkms.keys", Kind: quota.DimensionQuota, Unit: "keys"}),
				); err != nil {
					t.Fatalf("Register: %v", err)
				}
				svc := service()
				svc.SetPlanRecord(dimensions, nil)
				r, err := NewReservations(svc, testLogger())
				if err != nil {
					t.Fatalf("NewReservations: %v", err)
				}
				return svc, r
			}
			c.svc, c.a = member()
			_, c.b = member()
			if _, err := c.svc.CreateTenant(t.Context(), "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			test(t, c)
		})
	}
}

// limit sets the limits of acme.
func (c *reservationCluster) limit(t *testing.T, limits map[string]int64) {
	t.Helper()
	if _, err := c.svc.UpdateQuotas(t.Context(), "acme", &quota.Quotas{Layers: limits}); err != nil {
		t.Fatalf("UpdateQuotas(%v): %v", limits, err)
	}
}

// record returns the stored bytes of acme's record and their decoding.
func (c *reservationCluster) record(t *testing.T) (string, *TenantInfo) {
	t.Helper()
	raw, info, err := c.a.records.readTenantRecord(t.Context(), "acme")
	if err != nil {
		t.Fatalf("read the record: %v", err)
	}
	return string(raw), info
}

// wantUse checks the use stored for name and the number of open reservations.
func (c *reservationCluster) wantUse(t *testing.T, name string, use int64, open int) {
	t.Helper()
	_, info := c.record(t)
	wantEqual(t, "stored use of "+name, layerUse(info, name), use)
	got := 0
	for _, held := range info.Reservations {
		if held.State == reservationOpen {
			got++
		}
	}
	wantEqual(t, "open reservations", got, open)
}

func unit(id string) ReservationHolder { return ReservationHolder{Kind: "quicbaas.unit", ID: id} }

func units(n int64) map[string]int64      { return map[string]int64{"quicbaas.units": n} }
func containers(n int64) map[string]int64 { return map[string]int64{"quicbaas.containers": n} }

// must ends the test on the first error of a step that has to work.
func must(t testing.TB, errs ...error) {
	t.Helper()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

// wantExceeded checks that err refuses name's limit.
func wantExceeded(t *testing.T, what string, err error, name string) {
	t.Helper()
	exceeded, ok := errors.AsType[*QuotaExceededError](err)
	if !ok || exceeded.Resource != name || exceeded.TenantID != "acme" {
		t.Errorf("%s: err = %v, want the limit of %s exceeded", what, err, name)
	}
}

// answer registers quicbaas's question on both members, answered by exists.
func (c *reservationCluster) answer(t *testing.T, exists func() (bool, error)) {
	t.Helper()
	for _, member := range []*Reservations{c.a, c.b} {
		must(t, member.RegisterExists("quicbaas", func(context.Context, string, ReservationHolder) (bool, error) {
			return exists()
		}))
	}
}

// afterTheTime is later than any reservation of within a minute lasts.
func afterTheTime() time.Time { return time.Now().Add(time.Hour) }

func TestReserve_AllAmountsOrNone(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, map[string]int64{"quicbaas.units": 2, "xkms.keys": 1})
		before, _ := c.record(t)
		err := c.a.Reserve(ctx, "acme", unit("1"), map[string]int64{"quicbaas.units": 2, "xkms.keys": 2}, time.Minute)
		wantExceeded(t, "one amount too large", err, "xkms.keys")
		after, _ := c.record(t)
		wantEqual(t, "record after the refusal", after, before)

		must(t, c.a.Reserve(ctx, "acme", unit("2"), map[string]int64{"quicbaas.units": 2, "xkms.keys": 1}, time.Minute))
		wantExceeded(t, "units all reserved", c.b.Reserve(ctx, "acme", unit("3"), units(1), time.Minute), "quicbaas.units")
		must(t, c.b.Commit(ctx, "acme", unit("2")))
		c.wantUse(t, "quicbaas.units", 2, 0)
		c.wantUse(t, "xkms.keys", 1, 0)
	})
}

// Both members have read the record and counted before either writes.
func TestReserve_RaceForTheLastUnit(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		c.limit(t, containers(1))
		var arrived atomic.Int64
		both := make(chan struct{})
		c.containers.before = func() {
			if arrived.Add(1) == 2 {
				close(both)
			}
			<-both
		}
		members := []*Reservations{c.a, c.b}
		errs := make([]error, len(members))
		var wg sync.WaitGroup
		for i, member := range members {
			wg.Go(func() {
				errs[i] = member.Reserve(t.Context(), "acme", unit(strconv.Itoa(i)), containers(1), time.Minute)
			})
		}
		wg.Wait()
		if (errs[0] == nil) == (errs[1] == nil) {
			t.Fatalf("errors = %v, want one member to have the last container", errs)
		}
		wantExceeded(t, "the member that lost", errors.Join(errs...), "quicbaas.containers")
		c.wantUse(t, "quicbaas.containers", 0, 1)
	})
}

func TestReserve_SameHolderCountsOnce(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(2))
		must(t,
			c.a.Reserve(ctx, "acme", unit("1"), units(1), time.Minute),
			c.b.Reserve(ctx, "acme", unit("1"), units(1), time.Minute))
		c.wantUse(t, "quicbaas.units", 0, 1)
		must(t, c.a.Reserve(ctx, "acme", unit("1"), units(2), time.Minute))
		wantExceeded(t, "growth beyond the limit", c.a.Reserve(ctx, "acme", unit("1"), units(3), time.Minute), "quicbaas.units")

		must(t, c.a.Commit(ctx, "acme", unit("1")), c.b.Commit(ctx, "acme", unit("1")))
		c.wantUse(t, "quicbaas.units", 2, 0)
		committed, _ := c.record(t)
		must(t, c.b.Reserve(ctx, "acme", unit("1"), units(2), time.Minute))
		after, _ := c.record(t)
		wantEqual(t, "record after a repeat of a committed holder", after, committed)
		if err := c.b.Reserve(ctx, "acme", unit("1"), units(3), time.Minute); !isError[*InvalidReservationError](err) {
			t.Errorf("more than the holder has committed: err = %v", err)
		}

		must(t, c.a.Release(ctx, "acme", unit("1")), c.b.Release(ctx, "acme", unit("1")))
		c.wantUse(t, "quicbaas.units", 0, 0)
		_, info := c.record(t)
		wantEqual(t, "reservations left", len(info.Reservations), 0)
	})
}

func TestReserve_BelowUseRefusesGrowthOnly(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(4))
		must(t,
			c.a.Reserve(ctx, "acme", unit("large"), units(3), time.Minute),
			c.a.Commit(ctx, "acme", unit("large")),
			c.a.Reserve(ctx, "acme", unit("small"), units(1), time.Minute))

		c.limit(t, units(1))
		c.wantUse(t, "quicbaas.units", 3, 1)
		wantExceeded(t, "a create", c.a.Reserve(ctx, "acme", unit("new"), units(1), time.Minute), "quicbaas.units")
		must(t,
			c.a.Reserve(ctx, "acme", unit("large"), units(3), time.Minute),
			c.a.Reserve(ctx, "acme", unit("small"), units(1), time.Minute),
			c.a.Commit(ctx, "acme", unit("small")))
		c.wantUse(t, "quicbaas.units", 4, 0)

		must(t, c.a.Release(ctx, "acme", unit("large")))
		wantExceeded(t, "a create at the limit", c.a.Reserve(ctx, "acme", unit("new"), units(1), time.Minute), "quicbaas.units")
		must(t, c.a.Release(ctx, "acme", unit("small")), c.a.Reserve(ctx, "acme", unit("new"), units(1), time.Minute))
	})
}

func TestReserve_AbandonedIsGivenBack(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(1))
		c.answer(t, func() (bool, error) { return false, nil })
		must(t, c.a.Reserve(ctx, "acme", unit("stopped"), units(1), time.Minute))

		c.b.sweep(ctx, time.Now())
		wantExceeded(t, "before its time", c.b.Reserve(ctx, "acme", unit("next"), units(1), time.Minute), "quicbaas.units")
		c.b.sweep(ctx, afterTheTime())
		must(t, c.b.Reserve(ctx, "acme", unit("next"), units(1), time.Minute))

		err := c.a.Commit(ctx, "acme", unit("stopped"))
		if lapsed, ok := errors.AsType[*ReservationLapsedError](err); !ok || lapsed.Holder != unit("stopped") {
			t.Errorf("commit of a reservation given back: err = %v", err)
		}
		must(t, c.a.Release(ctx, "acme", unit("stopped")))
		c.wantUse(t, "quicbaas.units", 0, 1)

		// Its holder may reserve again once there is room.
		must(t,
			c.a.Release(ctx, "acme", unit("next")),
			c.a.Reserve(ctx, "acme", unit("stopped"), units(1), time.Minute),
			c.a.Commit(ctx, "acme", unit("stopped")))
		c.wantUse(t, "quicbaas.units", 1, 0)
	})
}

func TestReserve_AbandonedButExistingBecomesUse(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(1))
		c.answer(t, func() (bool, error) { return true, nil })
		must(t, c.a.Reserve(ctx, "acme", unit("1"), units(1), time.Minute))
		c.b.sweep(ctx, afterTheTime())
		c.wantUse(t, "quicbaas.units", 1, 0)
		must(t, c.a.Commit(ctx, "acme", unit("1")))
		c.wantUse(t, "quicbaas.units", 1, 0)
		must(t, c.a.Release(ctx, "acme", unit("1")))
		c.wantUse(t, "quicbaas.units", 0, 0)
	})
}

func TestReserve_AbandonedWithNoAnswerStays(t *testing.T) {
	stays := func(t *testing.T, c *reservationCluster) {
		t.Helper()
		ctx := t.Context()
		c.b.sweep(ctx, afterTheTime())
		c.wantUse(t, "quicbaas.units", 0, 1)
		wantExceeded(t, "the next create", c.a.Reserve(ctx, "acme", unit("next"), units(1), time.Minute), "quicbaas.units")
	}
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(1))
		must(t, c.a.Reserve(ctx, "acme", unit("1"), units(1), time.Minute))
		stays(t, c)
		// Another layer's answer is none for this one.
		must(t, c.b.RegisterExists("xkms", func(context.Context, string, ReservationHolder) (bool, error) { return false, nil }))
		stays(t, c)
		c.answer(t, func() (bool, error) { return false, errNoAnswer })
		stays(t, c)
		must(t, c.a.Commit(ctx, "acme", unit("1")))
		c.wantUse(t, "quicbaas.units", 1, 0)
	})
}

func TestReserve_CommittedOnAnotherMember(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(2))
		must(t,
			c.a.Reserve(ctx, "acme", unit("1"), units(1), time.Minute),
			c.a.Reserve(ctx, "acme", unit("2"), units(1), time.Minute),
			c.b.Commit(ctx, "acme", unit("1")),
			c.b.Release(ctx, "acme", unit("2")))
		c.wantUse(t, "quicbaas.units", 1, 0)
		must(t, c.a.Release(ctx, "acme", unit("1")))
		c.wantUse(t, "quicbaas.units", 0, 0)
	})
}

func TestReserve_FailedCountRefused(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		c.limit(t, containers(100))
		c.containers.fail.Store(true)
		before, _ := c.record(t)
		err := c.a.Reserve(t.Context(), "acme", unit("1"), containers(1), time.Minute)
		unavailable, ok := errors.AsType[*quota.CountUnavailableError](err)
		if !ok || unavailable.Name != "quicbaas.containers" || !errors.Is(err, errNoAnswer) {
			t.Errorf("err = %v, want the count of quicbaas.containers unavailable", err)
		}
		after, _ := c.record(t)
		wantEqual(t, "record after the refusal", after, before)
	})
}

// The layer's store is down: its count fails and its question has no answer.
func TestReserve_FailedCountGivesNothingBack(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, containers(1))
		c.answer(t, func() (bool, error) {
			n, err := c.containers.count(ctx, "acme")
			return n > 0, err
		})
		must(t, c.a.Reserve(ctx, "acme", unit("1"), containers(1), time.Minute))
		c.containers.fail.Store(true)
		before, _ := c.record(t)
		c.b.sweep(ctx, afterTheTime())
		if err := c.b.Reserve(ctx, "acme", unit("2"), containers(1), time.Minute); !isError[*quota.CountUnavailableError](err) {
			t.Errorf("err = %v, want the count unavailable", err)
		}
		after, _ := c.record(t)
		wantEqual(t, "record while nothing can be counted", after, before)

		c.containers.fail.Store(false)
		wantExceeded(t, "once it can be counted", c.b.Reserve(ctx, "acme", unit("2"), containers(1), time.Minute), "quicbaas.containers")
	})
}

func TestReserve_CountedUseEndsWithoutAWrite(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, containers(1))
		must(t, c.a.Reserve(ctx, "acme", unit("1"), containers(1), time.Minute))
		c.containers.n.Store(1)
		must(t, c.a.Commit(ctx, "acme", unit("1")))
		committed, info := c.record(t)
		wantEqual(t, "reservations of a counted use", len(info.Reservations), 0)
		wantEqual(t, "stored use of a counted dimension", layerUse(info, "quicbaas.containers"), int64(0))
		wantExceeded(t, "while it exists", c.b.Reserve(ctx, "acme", unit("2"), containers(1), time.Minute), "quicbaas.containers")

		c.containers.n.Store(0)
		ended, _ := c.record(t)
		wantEqual(t, "record after the use ended", ended, committed)
		must(t, c.b.Reserve(ctx, "acme", unit("2"), containers(1), time.Minute))
	})
}

func TestReserve_UnlimitedWritesNothing(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, map[string]int64{"quicbaas.units": -1, "quicbaas.containers": -1, "xkms.keys": 1})
		// Nothing is counted for a limit that is not there.
		c.containers.fail.Store(true)
		before, _ := c.record(t)
		must(t,
			c.a.Reserve(ctx, "acme", unit("1"), map[string]int64{"quicbaas.units": 1 << 40, "quicbaas.containers": 7}, time.Minute),
			c.a.Commit(ctx, "acme", unit("1")),
			c.a.Release(ctx, "acme", unit("1")))
		after, _ := c.record(t)
		wantEqual(t, "record", after, before)

		must(t, c.a.Reserve(ctx, "acme", unit("2"), map[string]int64{"quicbaas.units": 5, "xkms.keys": 1}, time.Minute))
		_, info := c.record(t)
		wantEqual(t, "amounts reserved next to an unlimited one", info.Reservations[0].Amounts, map[string]int64{"xkms.keys": 1})
	})
}

func TestReserve_CommittedIsNotGivenBack(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(3))
		// The second is committed, and the third reserved again, while the
		// question about them is asked.
		for _, member := range []*Reservations{c.a, c.b} {
			must(t, member.RegisterExists("quicbaas", func(_ context.Context, _ string, holder ReservationHolder) (bool, error) {
				if holder == unit("3") {
					return false, c.a.Reserve(ctx, "acme", holder, units(1), 2*time.Minute)
				}
				return false, c.a.Commit(ctx, "acme", holder)
			}))
		}
		must(t,
			c.a.Reserve(ctx, "acme", unit("1"), units(1), time.Minute),
			c.a.Commit(ctx, "acme", unit("1")),
			c.a.Reserve(ctx, "acme", unit("2"), units(1), time.Minute),
			c.a.Reserve(ctx, "acme", unit("3"), units(1), time.Minute))
		c.b.sweep(ctx, afterTheTime())
		c.wantUse(t, "quicbaas.units", 2, 1)
		must(t,
			c.a.Commit(ctx, "acme", unit("2")),
			c.a.Commit(ctx, "acme", unit("3")))
		c.b.sweep(ctx, afterTheTime())
		c.wantUse(t, "quicbaas.units", 3, 0)
		must(t,
			c.a.Release(ctx, "acme", unit("1")),
			c.a.Release(ctx, "acme", unit("2")),
			c.a.Release(ctx, "acme", unit("3")))
		c.wantUse(t, "quicbaas.units", 0, 0)
	})
}

func TestReserve_TooManyOpenRefused(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(1000))
		c.answer(t, func() (bool, error) { return false, nil })
		for i := range maxOpenReservations {
			must(t, c.a.Reserve(ctx, "acme", unit(strconv.Itoa(i)), units(1), time.Minute))
		}
		err := c.b.Reserve(ctx, "acme", unit("one more"), units(1), time.Minute)
		if many, ok := errors.AsType[*TooManyReservationsError](err); !ok || many.Limit != maxOpenReservations {
			t.Errorf("one more: err = %v", err)
		}
		must(t,
			c.b.Reserve(ctx, "acme", unit("0"), units(1), time.Minute),
			c.b.Commit(ctx, "acme", unit("0")),
			c.b.Reserve(ctx, "acme", unit("one more"), units(1), time.Minute))

		// The record remembers no more of the lapsed ones either.
		c.b.sweep(ctx, afterTheTime())
		must(t, c.a.Reserve(ctx, "acme", unit("last"), units(1), time.Minute))
		c.b.sweep(ctx, afterTheTime())
		_, info := c.record(t)
		wantEqual(t, "lines on the record", len(info.Reservations), 1+maxOpenReservations)
		if err := c.a.Commit(ctx, "acme", unit("last")); !isError[*ReservationLapsedError](err) {
			t.Errorf("commit of the last to lapse: err = %v", err)
		}
	})
}

func TestReserve_RefusesWhatItCannotHold(t *testing.T) {
	eachReservationCluster(t, func(t *testing.T, c *reservationCluster) {
		ctx := t.Context()
		c.limit(t, units(5))
		before, _ := c.record(t)
		invalid := isError[*InvalidReservationError]
		for name, refused := range map[string]struct {
			holder  ReservationHolder
			amounts map[string]int64
			within  time.Duration
			is      func(error) bool
		}{
			"kind without a layer": {ReservationHolder{Kind: "unit", ID: "1"}, units(1), time.Minute, invalid},
			"no id":                {unit(""), units(1), time.Minute, invalid},
			"long id":              {unit(string(make([]byte, maxHolderBytes+1))), units(1), time.Minute, invalid},
			"no amounts":           {unit("1"), nil, time.Minute, invalid},
			"zero amount":          {unit("1"), units(0), time.Minute, invalid},
			"no time":              {unit("1"), units(1), 0, invalid},
			"unknown dimension":    {unit("1"), map[string]int64{"other.things": 1}, time.Minute, isError[*quota.UnknownDimensionError]},
			"go-qrdb's own":        {unit("1"), map[string]int64{"databases": 1}, time.Minute, isError[*quota.DimensionNameError]},
			"no limit set":         {unit("1"), map[string]int64{"xkms.keys": 1}, time.Minute, isError[*QuotaExceededError]},
		} {
			if err := c.a.Reserve(ctx, "acme", refused.holder, refused.amounts, refused.within); !refused.is(err) {
				t.Errorf("%s: err = %v (%T)", name, err, err)
			}
		}
		if err := c.a.Reserve(ctx, "nobody", unit("1"), units(1), time.Minute); !errors.Is(err, ErrTenantNotFound) {
			t.Errorf("unknown tenant: err = %v", err)
		}
		inactive := errors.New("a member cannot keep it")
		c.a.records.(PlanRecordWiring).SetPlanRecord(c.a.records.reservable(), func() error { return inactive })
		if err := c.a.Reserve(ctx, "acme", unit("1"), units(1), time.Minute); !errors.Is(err, inactive) {
			t.Errorf("before every member keeps it: err = %v", err)
		}
		after, _ := c.record(t)
		wantEqual(t, "record", after, before)

		c.answer(t, func() (bool, error) { return false, nil })
		if err := c.a.RegisterExists("quicbaas", func(context.Context, string, ReservationHolder) (bool, error) { return false, nil }); !invalid(err) {
			t.Errorf("a second question: err = %v", err)
		}
	})
}

// A call that loses every write ends with a typed error and no reservation.
func TestReserve_EndsAfterItsAttempts(t *testing.T) {
	backoff := reservationBackoff
	reservationBackoff = &retry.ExponentialBackoff{}
	t.Cleanup(func() { reservationBackoff = backoff })

	store := &contendedSealStore{MemoryBackend: seal.NewMemoryBackend()}
	svc, _ := newTestServiceWithStore(t, store)
	svc.SetPlanRecord(layerDimensions(t, false), nil)
	r, err := NewReservations(svc, nil)
	must(t, err)
	if _, err := svc.CreateTenant(t.Context(), "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := svc.UpdateQuotas(t.Context(), "acme", &quota.Quotas{Layers: units(1)}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	store.swaps, store.lose = 0, maxReservationAttempts
	err = r.Reserve(t.Context(), "acme", unit("1"), units(1), time.Minute)
	if lost, ok := errors.AsType[*ConcurrentUpdateError](err); !ok || lost.Attempts != maxReservationAttempts {
		t.Errorf("err = %v, want *ConcurrentUpdateError after %d attempts", err, maxReservationAttempts)
	}
	wantEqual(t, "attempts", store.swaps, maxReservationAttempts)
	store.swaps, store.lose = 0, maxReservationAttempts-1
	must(t, r.Reserve(t.Context(), "acme", unit("1"), units(1), time.Minute))
}

// slowSwapStore takes as long over a swap as a commit of a cluster does, and
// counts those that were lost.
type slowSwapStore struct {
	*seal.MemoryBackend
	swaps, lost atomic.Int64
}

func (s *slowSwapStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	time.Sleep(time.Millisecond)
	swapped, err := s.MemoryBackend.CompareAndSwap(ctx, key, expected, next)
	s.swaps.Add(1)
	if !swapped {
		s.lost.Add(1)
	}
	return swapped, err
}

// BenchmarkReserve_ManyCreatesOfOneTenant measures one create, its reserve and
// its commit, while the given number of creates of the same tenant run.
func BenchmarkReserve_ManyCreatesOfOneTenant(b *testing.B) {
	for _, creates := range []int{1, 8, 32, 64} {
		b.Run(fmt.Sprintf("creates=%d", creates), func(b *testing.B) {
			store := &slowSwapStore{MemoryBackend: seal.NewMemoryBackend()}
			record := &TenantService{store: store, logger: testLogger()}
			dimensions := quota.NewRegistry(false)
			must(b, dimensions.Register("quicbaas", quota.Dimension{
				Name: "quicbaas.containers", Kind: quota.DimensionQuota, Unit: "containers",
				Count: func(context.Context, string) (int64, error) { return 0, nil },
			}))
			record.SetPlanRecord(dimensions, nil)
			must(b, store.Put(b.Context(), metadataPrefix+"acme",
				[]byte(`{"id":"acme","quotas":{"layers":{"quicbaas.containers":1000000}}}`)))
			r, err := NewReservations(record, testLogger())
			must(b, err)

			var next, conflicts atomic.Int64
			var wg sync.WaitGroup
			b.ResetTimer()
			for range creates {
				wg.Go(func() {
					for {
						n := next.Add(1)
						if n > int64(b.N) {
							return
						}
						holder := unit(strconv.FormatInt(n, 10))
						err := r.Reserve(b.Context(), "acme", holder, containers(1), time.Minute)
						if err == nil {
							err = r.Commit(b.Context(), "acme", holder)
						}
						if errors.Is(err, ErrConcurrentUpdate) {
							conflicts.Add(1)
						} else if err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			b.ReportMetric(float64(store.lost.Load())/float64(b.N), "lost-writes/op")
			b.ReportMetric(float64(conflicts.Load())/float64(b.N), "conflicts/op")
		})
	}
}
