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
	"testing"
)

// recordingDropHook counts the drops it prepared and the releases it ran.
type recordingDropHook struct {
	prepared []string
	released int
}

func (h *recordingDropHook) PrepareDrop(_ context.Context, tenantID, name string) func(context.Context) {
	h.prepared = append(h.prepared, tenantID+"/"+name)
	return func(context.Context) { h.released++ }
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
