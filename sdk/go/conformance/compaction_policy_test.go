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

package conformance

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// setPolicy sets the compaction policy of database db as tenantID, over the
// cell's transport.
func (c *compactionCell) setPolicy(t *testing.T, tenantID, db string, policy *transport.DatabaseCompactionConfig) (*transport.DatabaseInfo, error) {
	t.Helper()
	ctx := boundedCtx(t)
	if !c.tk.remote() {
		ctx = tenant.WithTenantID(auth.WithIdentity(ctx, &auth.Identity{
			Subject:  "compactor",
			TenantID: tenantID,
			Roles:    []string{c.roles[tenantID]},
		}), tenantID)
	}
	return c.base[tenantID].Database().UpdateDatabaseCompaction(ctx, transport.UpdateDatabaseCompactionRequest{Name: db, Compaction: policy})
}

// policy returns db's compaction policy as tenantID reads it.
// TestCompactionPolicy_OnEveryTransport: a tenant configures its database's
// scheduled compaction over the transport, and the node compacts THAT
// database as specified; a database whose tenant configured nothing is never
// compacted, and no tenant -- the system tenant included -- can configure a
// policy on another tenant's database.
func TestCompactionPolicy_OnEveryTransport(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCompactionCell(t, tk, server.WithCompactionInterval(25*time.Millisecond))

			revA := c.writeHistory(t, "tenant-a", "k")
			revB := c.writeHistory(t, "tenant-b", "k")
			revSys := c.writeHistory(t, tenantid.System, "k")

			// Neither another tenant nor the system tenant can configure a
			// policy on tenant-b's database. The passes that compact
			// tenant-a's database below prove the refusals left it none.
			for _, intruder := range []string{"tenant-a", tenantid.System} {
				if _, err := c.setPolicy(t, intruder, compactionDatabase("tenant-b"),
					&transport.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 1}); err == nil {
					t.Fatalf("%s: %s configured compaction on tenant-b's database", tk, intruder)
				}
			}

			// An invalid policy is refused.
			if _, err := c.setPolicy(t, "tenant-a", compactionDatabase("tenant-a"),
				&transport.DatabaseCompactionConfig{Mode: "revision"}); err == nil {
				t.Fatalf("%s: a revision policy with no retention was accepted", tk)
			}

			// tenant-a configures its own database: keep the last revision.
			info, err := c.setPolicy(t, "tenant-a", compactionDatabase("tenant-a"),
				&transport.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 1})
			if err != nil {
				t.Fatalf("%s: tenant-a sets its own policy: %v", tk, err)
			}
			if info.Compaction == nil || info.Compaction.Mode != "revision" || info.Compaction.RetainRevisions != 1 {
				t.Fatalf("%s: the returned policy = %+v", tk, info.Compaction)
			}

			// The scheduler compacts tenant-a's database as specified ... Only
			// the compaction refusal ends the wait: any other failed read says
			// nothing about the policy, and taking it for compaction sends the
			// test on to requireCompacted before the scheduler has run.
			deadline := time.Now().Add(callTimeout)
			poll := time.NewTicker(25 * time.Millisecond)
			defer poll.Stop()
			for {
				h := c.as(t, "tenant-a")
				_, err := h.mvcc.GetAtRevision(h.ctx, "k", revA)
				if isCompacted(err) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s: the configured policy never compacted tenant-a's database (last read: %v)", tk, err)
				}
				<-poll.C
			}
			c.requireCompacted(t, "tenant-a", "k", revA)
			// ... and nothing else: the passes that compacted tenant-a's
			// database left the databases with no policy intact.
			c.requireHistory(t, "tenant-b", "k", revB, "refused policy attempts and scheduler passes")
			c.requireHistory(t, tenantid.System, "k", revSys, "scheduler passes with no policy configured")

			// Turning it off returns the database to never-compacted.
			info, err = c.setPolicy(t, "tenant-a", compactionDatabase("tenant-a"), &transport.DatabaseCompactionConfig{Mode: "off"})
			if err != nil || info.Compaction != nil {
				t.Fatalf("%s: turning the policy off = %+v, %v", tk, info, err)
			}
		})
	}
}
