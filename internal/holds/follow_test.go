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

package holds_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

var errNoWatch = errors.New("no watch yet")

// serviceOver returns a member's hold service, with the kind "tenant" and the
// sources "billing" and "abuse", which anyone may act as.
func serviceOver(t *testing.T, m *member) *holds.Service {
	t.Helper()
	host := backend.NewLocalBackend(m.eng)
	t.Cleanup(func() { _ = host.Close() })
	anyone := func(context.Context, *auth.Identity) error { return nil }
	reg := holds.NewRegistry()
	if err := errors.Join(
		reg.RegisterKind("tenant"),
		reg.RegisterSource("billing", anyone, "unpaid"),
		reg.RegisterSource("abuse", anyone, "spam"),
	); err != nil {
		t.Fatalf("register: %v", err)
	}
	s, err := holds.NewService(reg, storeOver(t, m.eng), service.NewKVService(host, 1), nil, audit.FailClosed)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if s.Registry() != reg {
		t.Fatal("Registry is not the registry the service was given")
	}
	return s
}

// noRecovery stands for a member that never recovers from a snapshot.
func noRecovery(func()) func() { return func() {} }

// change places or lifts a hold as ada and checks that it changed something.
func change(t *testing.T, s *holds.Service, c holds.Change, id holds.ID, reason holds.Reason) {
	t.Helper()
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "ada", TenantID: "ops"})
	var changed bool
	var err error
	if c == holds.ChangePlaced {
		changed, err = s.Place(ctx, id, reason, "")
	} else {
		changed, err = s.Lift(ctx, id)
	}
	if err != nil || !changed {
		t.Fatalf("%s %+v = %v, %v, want a change", c, id, changed, err)
	}
}

func requireHeldBy(t *testing.T, s *holds.Service, target string, want ...string) {
	t.Helper()
	held, sources, err := s.IsHeld(context.Background(), "tenant", target)
	if err != nil || held != (len(want) > 0) || !slices.Equal(sources, want) {
		t.Fatalf("IsHeld(%s) = %v, %q, %v, want the sources %q", target, held, sources, err, want)
	}
}

func requireClosed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(eventWait):
		t.Fatal("the followers did not end")
	}
}

// One value answers, lists and raises what was placed and lifted through it.
// The questions need no follower. A listener taken before Follow gets the
// changes applied after it, and ends with ctx.
func TestFollow_ServiceAnswersAndRaises(t *testing.T) {
	m := newMember(t)
	s := serviceOver(t, m)
	early := s.Listen()
	acme, globex := hold("acme", "billing"), hold("globex", "billing")
	change(t, s, holds.ChangePlaced, acme, "unpaid")
	requireHeldBy(t, s, "acme", "billing")

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done, err := holds.Follow(ctx, s, m.hub, noRecovery)
	if err != nil {
		t.Fatalf("Follow: %v", err)
	}
	change(t, s, holds.ChangePlaced, globex, "unpaid")
	change(t, s, holds.ChangePlaced, hold("acme", "abuse"), "spam")
	requireEvents(t, early, placed(globex), placed(hold("acme", "abuse")))

	onAcme, err := s.ByTarget(ctx, "tenant", "acme")
	if err != nil || len(onAcme) != 2 || onAcme[0].Source != "abuse" || onAcme[1].Source != "billing" {
		t.Fatalf("ByTarget = %+v, %v, want the holds of abuse and billing", onAcme, err)
	}
	byBilling, err := s.BySource(ctx, "billing")
	if err != nil || len(byBilling) != 2 || byBilling[0].ID != acme || byBilling[1].ID != globex {
		t.Fatalf("BySource = %+v, %v, want the holds on acme and globex", byBilling, err)
	}

	change(t, s, holds.ChangeLifted, globex, "")
	requireEvents(t, early, lifted(globex))

	cancel()
	requireClosed(t, done)
	requireEnded(t, early)
	requireEnded(t, s.Listen())
	requireHeldBy(t, s, "acme", "abuse", "billing")
}

// A member whose watches do not open at first says so, answers from its store,
// and raises the changes made once the watch for them stands.
func TestFollow_WatchThatDoesNotOpenAtFirst(t *testing.T) {
	m := newMember(t)
	s := serviceOver(t, m)
	before, after := hold("acme", "billing"), hold("globex", "billing")
	change(t, s, holds.ChangePlaced, before, "unpaid")

	opened := make(chan struct{}, 1)
	watches := &flakyWatches{PrefixWatcher: m.hub}
	// The answers' watch, the events' watch and its first retry fail.
	watches.set(func() { opened <- struct{}{} }, errNoWatch, errNoWatch, errNoWatch)
	l := s.Listen()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done, err := holds.Follow(ctx, s, watches, noRecovery)
	if !errors.Is(err, errNoWatch) {
		t.Fatalf("Follow = %v, want %v", err, errNoWatch)
	}
	requireHeldBy(t, s, "acme", "billing")
	requireClosed(t, opened)

	// The watch stands before the standing holds are read, so the placing may
	// be among them, and is then not raised. The lifting always is.
	change(t, s, holds.ChangePlaced, after, "unpaid")
	requireHeldBy(t, s, "globex", "billing")
	change(t, s, holds.ChangeLifted, after, "")
	next, cancelNext := context.WithTimeout(ctx, eventWait)
	defer cancelNext()
	ev, err := l.Next(next)
	if err == nil && ev == placed(after) {
		ev, err = l.Next(next)
	}
	if err != nil || ev != lifted(after) {
		t.Fatalf("Next = %s %+v, %v, want the lifting of %+v", ev.Change, ev.ID, err, after)
	}

	cancel()
	requireClosed(t, done)
	requireEnded(t, l)
}
