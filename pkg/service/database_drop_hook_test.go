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

package service

import (
	"context"
	"errors"
	"slices"
	"testing"
)

// recordingDropHook counts the drops it prepared, the fenced steps and the
// releases it ran; events, when set, logs the fenced step in order.
type recordingDropHook struct {
	prepared []string
	fenced   int
	released int
	events   *[]string
}

func (h *recordingDropHook) PrepareDrop(_ context.Context, tenantID, name string) DropFencedStep {
	h.prepared = append(h.prepared, tenantID+"/"+name)
	return func(context.Context) func(context.Context) {
		h.fenced++
		if h.events != nil {
			*h.events = append(*h.events, "count")
		}
		return func(context.Context) { h.released++ }
	}
}

// orderReclaimer logs the fence and the reclamation of a drop.
type orderReclaimer struct{ events *[]string }

func (r orderReclaimer) FenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	*r.events = append(*r.events, "fence")
	return nil
}

func (r orderReclaimer) ReclaimDatabaseKeyspace(context.Context, string, string, string, string) error {
	*r.events = append(*r.events, "reclaim")
	return nil
}

func (orderReclaimer) UnfenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

// TestDropForTenant_DropHookCountsInsideTheFence: the hook's fenced step
// runs after the keyspace fence -- no write, such as a concurrent delete of
// a counted SQLite meta record, lands after it -- and before the data is
// reclaimed, so the count it settles is the database's final state.
func TestDropForTenant_DropHookCountsInsideTheFence(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	var events []string
	hook := &recordingDropHook{events: &events}
	svc.SetDropHook(hook)
	ctx := tenantCtx("tenant-hook")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("fenced")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	svc.manager.SetKeyspaceReclaimer(orderReclaimer{events: &events})
	if err := svc.DropForTenant(ctx, "fenced"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	if want := []string{"fence", "count", "reclaim"}; !slices.Equal(events, want) {
		t.Fatalf("drop order = %v, want %v", events, want)
	}
	if hook.released != 1 {
		t.Fatalf("released = %d, want 1", hook.released)
	}
}

// failingLogReclaimer passes the drop's precheck and then fails to reclaim
// the logs, so the manager's drop is refused after it began.
type failingLogReclaimer struct{}

var errReclaimLogs = errors.New("reclaim logs failed")

func (failingLogReclaimer) DropDatabaseLogs(context.Context, string, string, string) error {
	return errReclaimLogs
}

func (failingLogReclaimer) CheckDropDatabaseLogs(context.Context, string, string) error {
	return nil
}

func (failingLogReclaimer) CheckCreateDatabaseLogs(context.Context, string, string) error {
	return nil
}

func TestDropForTenant_DropHookReleasesOnlyOnSuccess(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	hook := &recordingDropHook{}
	svc.SetDropHook(hook)
	ctx := tenantCtx("tenant-hook")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("hooked")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if err := svc.DropForTenant(ctx, "hooked"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	if len(hook.prepared) != 1 || hook.prepared[0] != "tenant-hook/hooked" {
		t.Fatalf("prepared = %v, want [tenant-hook/hooked]", hook.prepared)
	}
	if hook.released != 1 {
		t.Fatalf("released after a successful drop = %d, want 1", hook.released)
	}
}

func TestDropForTenant_DropHookKeepsSlotsOnRefusedDrop(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	hook := &recordingDropHook{}
	svc.SetDropHook(hook)
	ctx := tenantCtx("tenant-hook")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("refused")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	svc.SetLogReclaimer(failingLogReclaimer{})
	if err := svc.DropForTenant(ctx, "refused"); err == nil {
		t.Fatal("DropForTenant with a failing log reclaim = nil, want an error")
	}
	if len(hook.prepared) != 1 {
		t.Fatalf("prepared = %v, want one prepare before the refusal", hook.prepared)
	}
	if hook.released != 0 {
		t.Fatalf("released after a refused drop = %d, want 0", hook.released)
	}
}
