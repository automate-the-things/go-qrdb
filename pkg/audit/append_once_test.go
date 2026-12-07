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

package audit

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// onceEvent is event n of tenantID keyed by deletion_id id.
func onceEvent(t *testing.T, n int, tenantID, id string) []byte {
	t.Helper()
	ev := fixedEvent(n, tenantID)
	ev.Resource, ev.Action = "tenant", "tenant_deleted"
	if id != "" {
		ev.Attributes = map[string]any{"deletion_id": id}
	}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestChain_AppendOnceToInstance_AppendsOncePerKey proves an event keyed by
// an attribute value reaches the tenant's chain once, a later event with the
// same key appends nothing, another key appends, and the chain verifies.
func TestChain_AppendOnceToInstance_AppendsOncePerKey(t *testing.T) {
	const tenantID = "acme"
	c := NewChain()
	store := memory.NewStorage()
	for i, tc := range []struct {
		id      string
		seq     uint64
		appends bool
	}{{"d-1", 1, true}, {"d-1", 0, false}, {"d-2", 2, true}} {
		seq, appended, err := c.AppendOnceToInstance(store, store, tenantID, "deletion_id", onceEvent(t, i, tenantID, tc.id))
		if err != nil || appended != tc.appends || seq != tc.seq {
			t.Fatalf("AppendOnceToInstance #%d(%s) = %d, %v, %v; want %d, %v", i, tc.id, seq, appended, err, tc.seq, tc.appends)
		}
	}
	report, err := c.Verify(store, tenantID)
	if err != nil || !report.Verified || report.Records != 2 {
		t.Fatalf("Verify = %+v, %v; want two verified records", report, err)
	}
	if head, err := vlog.ReadHead(store, vlog.AuditLogID(tenantID)); err != nil || head.Size != 2 {
		t.Fatalf("ReadHead = %+v, %v; want the two keyed events in the instance", head, err)
	}
}

// TestChain_AppendOnceToInstance_Refusals proves each refused event leaves
// the chain where it was.
func TestChain_AppendOnceToInstance_Refusals(t *testing.T) {
	const tenantID = "acme"
	zero := fixedEvent(0, tenantID)
	zero.Timestamp = time.Time{}
	zero.Attributes = map[string]any{"deletion_id": "d-1"}
	zeroRaw, _ := json.Marshal(zero)
	var (
		malformed *MalformedEventError
		missing   *MissingTimestampError
		mismatch  *TenantMismatchError
		badTenant *vlog.InvalidTenantIDError
		noKey     *MissingOnceKeyError
	)
	for name, tc := range map[string]struct {
		tenant, attr string
		entry        []byte
		target       any
	}{
		"slash in tenant": {"a/b", "deletion_id", onceEvent(t, 0, "", "d-1"), &badTenant},
		"malformed":       {tenantID, "deletion_id", []byte("{"), &malformed},
		"zero timestamp":  {tenantID, "deletion_id", zeroRaw, &missing},
		"tenant mismatch": {tenantID, "deletion_id", onceEvent(t, 0, "other", "d-1"), &mismatch},
		"no key value":    {tenantID, "deletion_id", onceEvent(t, 0, tenantID, ""), &noKey},
		"no key attr":     {tenantID, "", onceEvent(t, 0, tenantID, "d-1"), &noKey},
	} {
		t.Run(name, func(t *testing.T) {
			c := NewChain()
			store := memory.NewStorage()
			_, appended, err := c.AppendOnceToInstance(store, store, tc.tenant, tc.attr, tc.entry)
			if appended || !errors.As(err, tc.target) {
				t.Fatalf("AppendOnceToInstance = %v, %v; want %T", appended, err, tc.target)
			}
			if seq, _, _ := c.log.Head(tc.tenant); seq != 0 {
				t.Fatalf("a refused append advanced the chain to %d", seq)
			}
		})
	}
	if errors.Unwrap(&MalformedEventError{Err: errors.ErrUnsupported}) != errors.ErrUnsupported {
		t.Fatal("MalformedEventError does not unwrap to its cause")
	}
	if msg := (&MissingOnceKeyError{Attr: "deletion_id"}).Error(); !strings.Contains(msg, `"deletion_id"`) {
		t.Fatalf("MissingOnceKeyError = %q, want the attribute named", msg)
	}
}

// TestOnceKey_SeparatesItsParts proves no two distinct (resource, action,
// attribute, value) tuples share a once key.
func TestOnceKey_SeparatesItsParts(t *testing.T) {
	a := AuditEvent{Resource: "ab", Action: "c", Attributes: map[string]any{"k": "v"}}
	b := AuditEvent{Resource: "a", Action: "bc", Attributes: map[string]any{"k": "v"}}
	if OnceKey(a, "k") == OnceKey(b, "k") {
		t.Fatalf("OnceKey collides: %q", OnceKey(a, "k"))
	}
	if OnceKey(a, "k") != OnceKey(a, "k") {
		t.Fatal("OnceKey is not deterministic")
	}
}

// TestEmitOnce_KeysOnlyTheSameTenantAndAValue proves the ring buffer treats
// another tenant's event, or an event without a key value, as no match.
func TestEmitOnce_KeysOnlyTheSameTenantAndAValue(t *testing.T) {
	ring := NewRingBuffer(8)
	ctx := context.Background()
	ev := func(tenant string, attrs map[string]any) AuditEvent {
		return AuditEvent{TenantID: tenant, Resource: "tenant", Action: "tenant_deleted", Attributes: attrs}
	}
	keyed := map[string]any{"deletion_id": "d-1"}
	for i, e := range []AuditEvent{ev("acme", keyed), ev("other", keyed), ev("acme", nil), ev("acme", nil)} {
		if got, err := ring.EmitOnce(ctx, e, "deletion_id"); err != nil || !got {
			t.Fatalf("EmitOnce #%d = %v, %v; want appended", i, got, err)
		}
	}
	if DestinationID(nil) != "" {
		t.Fatal("DestinationID(nil) is not empty")
	}
}
