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

package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// wireCapBytes is the message cap of the smallest transport.
const wireCapBytes = 4 << 20

// sessionClock is a clock the test moves, and the expiry timer that runs on
// it.
type sessionClock struct {
	mu      sync.Mutex
	now     time.Time
	due     time.Time
	fire    func()
	stopped int
}

func (c *sessionClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *sessionClock) afterFunc(d time.Duration, f func()) interface{ Stop() bool } {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.due, c.fire = c.now.Add(d), f
	return c
}

func (c *sessionClock) Stop() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopped++
	armed := c.fire != nil
	c.fire = nil
	return armed
}

// advance moves the clock and leaves the timer alone, as when a request
// arrives before the timer runs.
func (c *sessionClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// run moves the clock and runs the timer each time it comes due.
func (c *sessionClock) run(d time.Duration) {
	c.mu.Lock()
	end := c.now.Add(d)
	for c.fire != nil && !c.due.After(end) {
		fire := c.fire
		c.now, c.fire = c.due, nil
		c.mu.Unlock()
		fire()
		c.mu.Lock()
	}
	c.now = end
	c.mu.Unlock()
}

func (c *sessionClock) armed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fire != nil
}

// newSessionService attaches src and dst to a backup service on a test clock.
func newSessionService(t *testing.T, signer *TenantBundleSigner, src tenantSessionSource, dst TenantImportTarget) (*BackupService, *sessionClock) {
	t.Helper()
	clock := &sessionClock{now: time.Unix(1_800_000_000, 0)}
	svc := newTenantExportService(t, signer)
	svc.transfer = tenantTransfer{src: src, dst: dst}
	svc.transferNow = clock.Now
	svc.sessions.afterFunc = clock.afterFunc
	return svc, clock
}

// heldTransfers returns how many sessions svc holds and their bytes.
func heldTransfers(svc *BackupService) (sessions, held int) {
	svc.sessions.mu.Lock()
	defer svc.sessions.mu.Unlock()
	for _, session := range svc.sessions.open {
		held += cap(session.data)
	}
	return len(svc.sessions.open), held
}

func requireNothingHeld(t *testing.T, svc *BackupService) {
	t.Helper()
	sessions, held := heldTransfers(svc)
	require.Zero(t, sessions, "open sessions")
	require.Zero(t, held, "held bytes")
}

func requireNoSession(t *testing.T, err error) {
	t.Helper()
	var missing *ImportSessionNotFoundError
	require.ErrorAs(t, err, &missing)
}

func requireQuota(t *testing.T, err error, kind string, limit int64) {
	t.Helper()
	var quota *ImportQuotaExceededError
	require.ErrorAs(t, err, &quota)
	require.Equal(t, ImportQuotaExceededError{Kind: kind, Limit: limit}, *quota)
}

func requireBadRequest(t *testing.T, err error) {
	t.Helper()
	var bad *tenantTransferRequestError
	require.ErrorAs(t, err, &bad)
}

// adminOf is an administrator of tenantID.
func adminOf(ctx context.Context, tenantID string) context.Context {
	return auth.WithIdentity(ctx, &auth.Identity{TenantID: tenantID, Subject: "admin", UserID: 3})
}

func (m *memTenantSource) tenantExportRecord(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	m.reads++
	return &tenant.TenantInfo{ID: tenantID, Name: "Acme"}, nil
}

func sessionExportOptions(t *testing.T) ExportTenantOptions {
	t.Helper()
	return ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE1)}
}

func sessionImportOptions(t *testing.T) ImportTenantOptions {
	t.Helper()
	return ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: importAdmin(t)}
}

// download reads an export session to its end.
func download(ctx context.Context, t *testing.T, svc TenantTransferSessionServicer, id string) (bundle []byte, chunks int) {
	t.Helper()
	for {
		chunk, eof, err := svc.ReadTenantExport(ctx, id, uint64(len(bundle)))
		require.NoError(t, err)
		require.LessOrEqual(t, len(chunk), tenantTransferChunkBytes)
		bundle = append(bundle, chunk...)
		chunks++
		if eof {
			return bundle, chunks
		}
	}
}

// upload appends bundle to an import session.
func upload(ctx context.Context, t *testing.T, svc TenantTransferSessionServicer, id string, bundle []byte) {
	t.Helper()
	for seq := uint64(0); len(bundle) > 0; seq++ {
		n := min(len(bundle), tenantTransferChunkBytes)
		require.NoError(t, svc.AppendTenantImport(ctx, id, seq, bundle[:n]))
		bundle = bundle[n:]
	}
}

// largeTenant puts more than wireCapBytes of random values into acme.
func largeTenant(t *testing.T) (*transferNode, map[string]string) {
	t.Helper()
	src := newTransferNode(t)
	src.addTenant(t, "acme")
	pairs := map[string]string{}
	for i := range 80 {
		value := make([]byte, 64<<10)
		_, err := rand.Read(value)
		require.NoError(t, err)
		pairs[fmt.Sprintf("k/%03d", i)] = string(value)
	}
	src.addDatabase(t, "acme", "orders", pairs)
	return src, pairs
}

// requireNothingImported fails if dst has the tenant or any database.
func requireNothingImported(t *testing.T, dst *transferNode) {
	t.Helper()
	dst.requireNoTenant(t)
	databases, err := dst.databases.TenantDatabases(t.Context(), "acme")
	require.NoError(t, err)
	require.Empty(t, databases)
	require.Zero(t, dst.views.resolved.Load(), "the import reached a database")
}

func TestTenantTransferSession_RoundTripOverWireCap(t *testing.T) {
	ctx, platform := adminOf(t.Context(), "acme"), adminOf(t.Context(), "system")
	signer := newTestTenantBundleSigner(t)
	src, pairs := largeTenant(t)
	dst := newTransferNode(t)
	from, fromClock := newSessionService(t, signer, src.store, src.store)
	to, _ := newSessionService(t, signer, dst.store, dst.store)

	id, exported, err := from.BeginTenantExport(ctx, sessionExportOptions(t))
	require.NoError(t, err)
	assert.NotEmpty(t, exported.BundleID)
	assert.Contains(t, exported.Databases, "orders")
	assert.Empty(t, exported.Bundle, "the bundle is read from the session")
	require.True(t, fromClock.armed(), "an export session expires without traffic")

	bundle, chunks := download(ctx, t, from, id)
	require.Greater(t, len(bundle), wireCapBytes)
	require.Greater(t, chunks, 4)
	requireNothingHeld(t, from)
	_, _, err = from.ReadTenantExport(ctx, id, 0)
	requireNoSession(t, err)

	id, err = to.BeginTenantImport(platform, sessionImportOptions(t))
	require.NoError(t, err)
	upload(platform, t, to, id, bundle)
	requireNothingImported(t, dst)

	imported, err := to.CommitTenantImport(platform, id)
	require.NoError(t, err)
	assert.Equal(t, exported.BundleID, imported.BundleID)
	assert.Equal(t, exported.Databases, imported.Databases)
	dst.requireActive(t)
	got, _ := dst.read(t, "acme", "orders")
	assert.Equal(t, pairs, got)
	requireNothingHeld(t, to)
	_, err = to.CommitTenantImport(platform, id)
	requireNoSession(t, err)
}

func TestTenantTransferSession_TamperedChunkNeverPublishes(t *testing.T) {
	ctx := adminOf(t.Context(), "acme")
	signer := newTestTenantBundleSigner(t)
	src, _ := largeTenant(t)
	dst := newTransferNode(t)
	from, _ := newSessionService(t, signer, src.store, src.store)
	to, _ := newSessionService(t, signer, dst.store, dst.store)
	id, _, err := from.BeginTenantExport(ctx, sessionExportOptions(t))
	require.NoError(t, err)
	bundle, chunks := download(ctx, t, from, id)

	altered := map[string][]byte{
		"the last chunk is missing": bundle[:(chunks-1)*tenantTransferChunkBytes],
		"nothing was appended":      nil,
	}
	for i := range chunks {
		changed := bytes.Clone(bundle)
		changed[min(i*tenantTransferChunkBytes+tenantTransferChunkBytes/2, len(changed)-1)] ^= 1
		altered[fmt.Sprintf("chunk %d is changed", i)] = changed
	}
	swapped := bytes.Clone(bundle)
	copy(swapped[tenantTransferChunkBytes:], bundle[2*tenantTransferChunkBytes:3*tenantTransferChunkBytes])
	copy(swapped[2*tenantTransferChunkBytes:], bundle[tenantTransferChunkBytes:2*tenantTransferChunkBytes])
	altered["two chunks are swapped"] = swapped

	for name, data := range altered {
		t.Run(name, func(t *testing.T) {
			id, err := to.BeginTenantImport(t.Context(), sessionImportOptions(t))
			require.NoError(t, err)
			upload(t.Context(), t, to, id, data)
			_, err = to.CommitTenantImport(t.Context(), id)
			require.Error(t, err)
			requireNothingImported(t, dst)
			requireNothingHeld(t, to)
			_, err = to.CommitTenantImport(t.Context(), id)
			requireNoSession(t, err)
		})
	}
}

func TestTenantTransferSession_OwnerAndExpiry(t *testing.T) {
	const chunk = "some of a bundle"
	as := func(ctx context.Context, id auth.Identity) context.Context { return auth.WithIdentity(ctx, &id) }
	alice := auth.Identity{TenantID: "acme", Subject: "alice", UserID: 7}

	t.Run("only the caller that began a session reaches it", func(t *testing.T) {
		signer := newTestTenantBundleSigner(t)
		svc, _ := newSessionService(t, signer, tenantExportFixture(), &memTenantTarget{})

		for _, tc := range []struct {
			name          string
			owner, caller context.Context
		}{
			{"another subject", as(t.Context(), alice), as(t.Context(), auth.Identity{TenantID: "acme", Subject: "bob", UserID: 8})},
			{"another tenant", as(t.Context(), alice), as(t.Context(), auth.Identity{TenantID: "other", Subject: "alice", UserID: 7})},
			{"no account", as(t.Context(), alice), as(t.Context(), auth.Identity{TenantID: "acme", Subject: "alice"})},
			{"no identity", as(t.Context(), alice), tenant.WithTenantID(t.Context(), "acme")},
			{"an identity on an embedded caller's", tenant.WithTenantID(t.Context(), "acme"), as(t.Context(), alice)},
			{"another tenant without an identity", tenant.WithTenantID(t.Context(), "acme"), tenant.WithTenantID(t.Context(), "other")},
			{"no tenant on an embedded caller's", tenant.WithTenantID(t.Context(), "acme"), t.Context()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exportID, _, err := svc.BeginTenantExport(tc.owner, sessionExportOptions(t))
				require.NoError(t, err)
				importID, err := svc.BeginTenantImport(tc.owner, sessionImportOptions(t))
				require.NoError(t, err)

				// The refusal is the one an unknown session gets.
				refusals := func(exportID, importID string) []error {
					_, _, read := svc.ReadTenantExport(tc.caller, exportID, 1<<40)
					_, commit := svc.CommitTenantImport(tc.caller, importID)
					return []error{
						read, commit,
						svc.AppendTenantImport(tc.caller, importID, 9, []byte(chunk)),
						svc.AbortTenantImport(tc.caller, importID),
					}
				}
				for i, got := range refusals(exportID, importID) {
					requireNoSession(t, got)
					want := &ImportSessionNotFoundError{SessionID: importID}
					if i == 0 {
						want.SessionID = exportID
					}
					assert.Equal(t, want, got)
				}
				for _, got := range refusals("unknown", "unknown") {
					assert.Equal(t, &ImportSessionNotFoundError{SessionID: "unknown"}, got)
				}

				// The owner still has both sessions, each for its own kind.
				_, _, err = svc.ReadTenantExport(tc.owner, importID, 0)
				requireNoSession(t, err)
				requireNoSession(t, svc.AbortTenantImport(tc.owner, exportID))
				require.NoError(t, svc.AppendTenantImport(tc.owner, importID, 0, []byte(chunk)))
				require.NoError(t, svc.AbortTenantImport(tc.owner, importID))
				_, eof, err := svc.ReadTenantExport(tc.owner, exportID, 0)
				require.NoError(t, err)
				require.True(t, eof)
				requireNothingHeld(t, svc)
			})
		}
	})

	t.Run("a delegation and its principal are two callers", func(t *testing.T) {
		svc, _ := newSessionService(t, newTestTenantBundleSigner(t), tenantExportFixture(), &memTenantTarget{})
		id, err := svc.BeginTenantImport(as(t.Context(), alice), sessionImportOptions(t))
		require.NoError(t, err)
		svc.sessions.open[id].owner.delegation = "d1"
		requireNoSession(t, svc.AbortTenantImport(as(t.Context(), alice), id))
	})

	// A complete bundle was appended in each case below, so that only the
	// end of the session keeps the tenant from being created.
	begin := func(t *testing.T) (*BackupService, *sessionClock, *transferNode, string) {
		t.Helper()
		signer := newTestTenantBundleSigner(t)
		dst := newTransferNode(t)
		svc, clock := newSessionService(t, signer, tenantExportFixture(), dst.store)
		id, err := svc.BeginTenantImport(t.Context(), sessionImportOptions(t))
		require.NoError(t, err)
		upload(t.Context(), t, svc, id, exportAcme(t, svc, writeTestKeyFile(t, 0xE1)).Bundle)
		_, held := heldTransfers(svc)
		require.NotZero(t, held)
		return svc, clock, dst, id
	}
	ended := func(t *testing.T, svc *BackupService, dst *transferNode, id string) {
		t.Helper()
		requireNothingHeld(t, svc)
		_, err := svc.CommitTenantImport(t.Context(), id)
		requireNoSession(t, err)
		requireNoSession(t, svc.AppendTenantImport(t.Context(), id, 1, []byte(chunk)))
		requireNoSession(t, svc.AbortTenantImport(t.Context(), id))
		requireNothingImported(t, dst)
	}

	t.Run("an aborted import leaves nothing", func(t *testing.T) {
		svc, _, dst, id := begin(t)
		require.NoError(t, svc.AbortTenantImport(t.Context(), id))
		ended(t, svc, dst, id)
	})
	t.Run("an idle import expires without traffic", func(t *testing.T) {
		svc, clock, dst, id := begin(t)
		clock.run(tenantTransferIdleTimeout)
		requireNothingHeld(t, svc)
		require.False(t, clock.armed(), "nothing is left to expire")
		ended(t, svc, dst, id)
	})
	t.Run("a request does not reach a session past its time", func(t *testing.T) {
		svc, clock, dst, id := begin(t)
		clock.advance(tenantTransferIdleTimeout)
		_, err := svc.CommitTenantImport(t.Context(), id)
		requireNoSession(t, err)
		ended(t, svc, dst, id)
	})
	t.Run("use keeps a session open", func(t *testing.T) {
		svc, clock, _, id := begin(t)
		clock.run(tenantTransferIdleTimeout - time.Second)
		require.NoError(t, svc.AppendTenantImport(t.Context(), id, 1, []byte(chunk)))
		clock.run(tenantTransferIdleTimeout - time.Second)
		sessions, _ := heldTransfers(svc)
		require.Equal(t, 1, sessions)
		require.True(t, clock.armed(), "the timer is set again for the later end")
		clock.run(time.Second)
		requireNothingHeld(t, svc)
	})
	t.Run("another caller does not keep a session open", func(t *testing.T) {
		svc, clock, _, id := begin(t)
		clock.run(tenantTransferIdleTimeout - time.Second)
		requireNoSession(t, svc.AppendTenantImport(as(t.Context(), alice), id, 1, []byte(chunk)))
		clock.run(time.Second)
		requireNothingHeld(t, svc)
	})
	t.Run("Close releases every session", func(t *testing.T) {
		svc, clock, dst, id := begin(t)
		_, _, err := svc.BeginTenantExport(as(t.Context(), alice), sessionExportOptions(t))
		require.NoError(t, err)
		require.NoError(t, svc.Close())
		require.NoError(t, svc.Close())
		require.Equal(t, 1, clock.stopped)
		ended(t, svc, dst, id)
		_, err = svc.BeginTenantImport(t.Context(), sessionImportOptions(t))
		require.ErrorIs(t, err, ErrNodeClosed)
		_, _, err = svc.BeginTenantExport(as(t.Context(), alice), sessionExportOptions(t))
		require.ErrorIs(t, err, ErrNodeClosed)
	})
	t.Run("the timer of a node is stopped by Close", func(t *testing.T) {
		svc, _ := newSessionService(t, newTestTenantBundleSigner(t), tenantExportFixture(), &memTenantTarget{})
		svc.sessions.afterFunc, svc.transferNow = nil, nil
		_, err := svc.BeginTenantImport(t.Context(), sessionImportOptions(t))
		require.NoError(t, err)
		require.NotNil(t, svc.sessions.expiry)
		require.NoError(t, svc.Close())
		require.Nil(t, svc.sessions.expiry)
	})
}

// hookedSource calls hook when the export lists the databases.
type hookedSource struct {
	*memTenantSource
	hook func()
}

func (h *hookedSource) ListTenantDatabases(ctx context.Context, tenantID string) ([]string, error) {
	h.hook()
	return h.memTenantSource.ListTenantDatabases(ctx, tenantID)
}

func TestTenantTransferSession_Limits(t *testing.T) {
	ctx := adminOf(t.Context(), "acme")
	signer := newTestTenantBundleSigner(t)
	importInto := func(t *testing.T) (*BackupService, *memTenantTarget, string) {
		t.Helper()
		dst := &memTenantTarget{}
		svc, _ := newSessionService(t, signer, tenantExportFixture(), dst)
		id, err := svc.BeginTenantImport(ctx, sessionImportOptions(t))
		require.NoError(t, err)
		return svc, dst, id
	}

	t.Run("open sessions", func(t *testing.T) {
		src := tenantExportFixture()
		svc, clock := newSessionService(t, signer, src, &memTenantTarget{})
		var last string
		for range tenantTransferMaxOpen {
			id, err := svc.BeginTenantImport(ctx, sessionImportOptions(t))
			require.NoError(t, err)
			last = id
		}
		_, err := svc.BeginTenantImport(ctx, sessionImportOptions(t))
		requireQuota(t, err, "sessions", tenantTransferMaxOpen)
		_, _, err = svc.BeginTenantExport(ctx, sessionExportOptions(t))
		requireQuota(t, err, "sessions", tenantTransferMaxOpen)
		require.Zero(t, src.reads, "a refused export read the tenant")

		require.NoError(t, svc.AbortTenantImport(ctx, last))
		_, err = svc.BeginTenantImport(ctx, sessionImportOptions(t))
		require.NoError(t, err, "an aborted session gives its place back")
		clock.advance(tenantTransferIdleTimeout)
		_, err = svc.BeginTenantImport(ctx, sessionImportOptions(t))
		require.NoError(t, err, "an expired session gives its place back")
		sessions, _ := heldTransfers(svc)
		require.Equal(t, 1, sessions)
	})

	t.Run("an export being built holds a place", func(t *testing.T) {
		src := &hookedSource{memTenantSource: tenantExportFixture()}
		svc, clock := newSessionService(t, signer, src, &memTenantTarget{})
		src.hook = func() {
			clock.advance(2 * tenantTransferIdleTimeout)
			for range tenantTransferMaxOpen - 1 {
				_, err := svc.BeginTenantImport(ctx, sessionImportOptions(t))
				require.NoError(t, err)
			}
			_, err := svc.BeginTenantImport(ctx, sessionImportOptions(t))
			requireQuota(t, err, "sessions", tenantTransferMaxOpen)
		}
		id, _, err := svc.BeginTenantExport(ctx, sessionExportOptions(t))
		require.NoError(t, err, "a slow build does not expire")
		download(ctx, t, svc, id)
	})

	t.Run("an import being committed holds a place", func(t *testing.T) {
		svc, dst, id := importInto(t)
		upload(ctx, t, svc, id, exportAcme(t, svc, writeTestKeyFile(t, 0xE1)).Bundle)
		restored := false
		dst.onRestore = func() {
			restored = true
			sessions, _ := heldTransfers(svc)
			require.Equal(t, 1, sessions)
			_, err := svc.CommitTenantImport(ctx, id)
			requireNoSession(t, err)
			requireNoSession(t, svc.AbortTenantImport(ctx, id))
		}
		_, err := svc.CommitTenantImport(ctx, id)
		require.NoError(t, err)
		require.True(t, restored)
		require.True(t, dst.active)
		requireNothingHeld(t, svc)
	})

	t.Run("a node closed during the build keeps no bundle", func(t *testing.T) {
		src := &hookedSource{memTenantSource: tenantExportFixture()}
		svc, clock := newSessionService(t, signer, src, &memTenantTarget{})
		src.hook = func() { require.NoError(t, svc.Close()) }
		_, _, err := svc.BeginTenantExport(ctx, sessionExportOptions(t))
		require.ErrorIs(t, err, ErrNodeClosed)
		requireNothingHeld(t, svc)
		require.False(t, clock.armed())
	})

	t.Run("a failed export gives its place back", func(t *testing.T) {
		svc, _ := newSessionService(t, signer, &memTenantSource{snapErr: errTransferTest, dbs: tenantExportFixture().dbs}, &memTenantTarget{})
		_, _, err := svc.BeginTenantExport(ctx, sessionExportOptions(t))
		require.ErrorIs(t, err, errTransferTest)
		requireNothingHeld(t, svc)
	})

	t.Run("bundle size", func(t *testing.T) {
		svc, dst, id := importInto(t)
		svc.transferMaxBytes = 10
		require.NoError(t, svc.AppendTenantImport(ctx, id, 0, make([]byte, 10)), "the cap itself is allowed")
		requireQuota(t, svc.AppendTenantImport(ctx, id, 1, []byte("x")), "bytes", 10)
		requireNothingHeld(t, svc)
		_, err := svc.CommitTenantImport(ctx, id)
		requireNoSession(t, err)
		require.Empty(t, dst.verbs)

		_, _, err = svc.BeginTenantExport(ctx, sessionExportOptions(t))
		requireQuota(t, err, "bytes", 10)
		requireNothingHeld(t, svc)
	})

	t.Run("chunk size", func(t *testing.T) {
		svc, _, id := importInto(t)
		requireBadRequest(t, svc.AppendTenantImport(ctx, id, 0, nil))
		requireBadRequest(t, svc.AppendTenantImport(ctx, id, 0, make([]byte, tenantTransferChunkBytes+1)))
		require.NoError(t, svc.AppendTenantImport(ctx, id, 0, make([]byte, tenantTransferChunkBytes)))
	})

	t.Run("chunk sequence", func(t *testing.T) {
		svc, _, id := importInto(t)
		refused := func(seq uint64, chunk string, want uint64) {
			t.Helper()
			var sequence *ImportSequenceError
			require.ErrorAs(t, svc.AppendTenantImport(ctx, id, seq, []byte(chunk)), &sequence)
			require.Equal(t, ImportSequenceError{SessionID: id, Got: seq, Want: want}, *sequence)
		}
		refused(1, "one", 0)
		require.NoError(t, svc.AppendTenantImport(ctx, id, 0, []byte("zero,")))
		require.NoError(t, svc.AppendTenantImport(ctx, id, 1, []byte("one,")))
		require.NoError(t, svc.AppendTenantImport(ctx, id, 1, []byte("one,")), "a repeat of the last chunk")
		refused(1, "uno,", 2)
		refused(0, "zero,", 2)
		refused(3, "three", 2)
		require.Equal(t, "zero,one,", string(svc.sessions.open[id].data))
	})

	t.Run("read offset", func(t *testing.T) {
		svc, _ := newSessionService(t, signer, tenantExportFixture(), &memTenantTarget{})
		id, _, err := svc.BeginTenantExport(ctx, sessionExportOptions(t))
		require.NoError(t, err)
		_, size := heldTransfers(svc)
		_, _, err = svc.ReadTenantExport(ctx, id, uint64(size))
		requireBadRequest(t, err)
		assert.Contains(t, err.Error(), "offset")
		_, _, err = svc.ReadTenantExport(ctx, id, ^uint64(0))
		requireBadRequest(t, err)
		tail, eof, err := svc.ReadTenantExport(ctx, id, 1)
		require.NoError(t, err)
		require.True(t, eof)
		require.NotEmpty(t, tail)
	})

	t.Run("a session needs a store, a rung and no inline bundle", func(t *testing.T) {
		svc := newTenantExportService(t, signer)
		var unsigned *TenantExportSigningKeyRequiredError
		_, _, err := svc.BeginTenantExport(ctx, sessionExportOptions(t))
		require.ErrorAs(t, err, &unsigned)
		_, err = svc.BeginTenantImport(ctx, sessionImportOptions(t))
		require.ErrorAs(t, err, &unsigned)
		_, err = svc.CommitTenantImport(ctx, "unknown")
		require.ErrorAs(t, err, &unsigned)

		var rung *TenantImportIsolationError
		_, err = svc.BeginTenantImport(ctx, ImportTenantOptions{})
		require.ErrorAs(t, err, &rung)
		_, err = svc.BeginTenantImport(ctx, ImportTenantOptions{Bundle: []byte("x"), Isolation: tenant.IsolationPrefix})
		requireBadRequest(t, err)
	})
}

func TestTenantTransferSession_ExportIsOfTheCallersTenant(t *testing.T) {
	signer := newTestTenantBundleSigner(t)
	export := func(t *testing.T, ctx context.Context, requested string) (*BackupService, *memTenantSource, *TenantExportResult, error) {
		t.Helper()
		src := tenantExportFixture()
		src.dbs["system"] = map[string][]byte{"platform": []byte("the deployment's own")}
		svc, clock := newSessionService(t, signer, src, &memTenantTarget{})
		opts := sessionExportOptions(t)
		opts.TenantID = requested
		id, result, err := svc.BeginTenantExport(ctx, opts)
		if err != nil {
			require.Empty(t, id)
			require.False(t, clock.armed())
		}
		return svc, src, result, err
	}

	for _, tc := range []struct {
		name      string
		caller    context.Context
		tenantID  string
		requested string
		refused   string // the tenant the refusal names
	}{
		{"the system tenant's administrator", adminOf(t.Context(), "system"), "system", "acme", "acme"},
		{"the system tenant's administrator, of its own tenant", adminOf(t.Context(), "system"), "system", "system", "system"},
		{"the system tenant's administrator, naming none", adminOf(t.Context(), "system"), "system", "", "system"},
		{"an identity without a tenant", adminOf(t.Context(), ""), "system", "acme", "acme"},
		{"a caller without an identity or a tenant", t.Context(), "system", "acme", "acme"},
		{"another tenant's administrator", adminOf(t.Context(), "other"), "other", "acme", "acme"},
		{"another tenant's administrator on a context bound to the tenant", adminOf(tenant.WithTenantID(t.Context(), "acme"), "other"), "other", "acme", "acme"},
		{"another tenant without an identity", tenant.WithTenantID(t.Context(), "other"), "other", "acme", "acme"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, src, result, err := export(t, tc.caller, tc.requested)
			var denied *tenant.CrossTenantDeniedError
			require.ErrorAs(t, err, &denied)
			assert.Equal(t, tc.tenantID, denied.IdentityTenantID)
			assert.Equal(t, tc.refused, denied.RequestedTenantID)
			require.Nil(t, result)
			require.Zero(t, src.reads, "a refused export read the tenant")
			requireNothingHeld(t, svc)
		})
	}

	for _, tc := range []struct {
		name      string
		caller    context.Context
		requested string
		databases []string
	}{
		{"its administrator", adminOf(t.Context(), "acme"), "acme", []string{"metrics", "orders", "users"}},
		{"its administrator, naming none", adminOf(t.Context(), "acme"), "", []string{"metrics", "orders", "users"}},
		{"the other tenant's administrator, naming none", adminOf(t.Context(), "other"), "", []string{"secret"}},
		{"an embedded caller bound to it", tenant.WithTenantID(t.Context(), "acme"), "acme", []string{"metrics", "orders", "users"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, result, err := export(t, tc.caller, tc.requested)
			require.NoError(t, err)
			require.Equal(t, tc.databases, result.Databases)
		})
	}
}

func TestTenantTransferSession_TenantFactsComeFromTheRecord(t *testing.T) {
	ctx := adminOf(t.Context(), "acme")
	signer := newTestTenantBundleSigner(t)
	forged := func(t *testing.T) ExportTenantOptions {
		t.Helper()
		opts := sessionExportOptions(t)
		opts.TenantName, opts.Isolation = "Forged", tenant.IsolationRaft
		return opts
	}

	for _, tc := range []struct {
		name      string
		info      *tenant.TenantInfo // answered in place of the record
		opts      func(t *testing.T) ExportTenantOptions
		isolation tenant.IsolationType
		want      string
	}{
		{"the caller names others", nil, forged, tenant.IsolationPrefix, "Acme"},
		{"the caller names none", nil, sessionExportOptions, tenant.IsolationPrefix, "Acme"},
		{"the record changed", &tenant.TenantInfo{ID: "acme", Name: "Acme Two", IsolationType: tenant.IsolationBarrier}, forged, tenant.IsolationBarrier, "Acme Two"},
		{"the record holds no isolation", &tenant.TenantInfo{ID: "acme", Name: "Acme"}, forged, tenant.IsolationPrefix, "Acme"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newTransferNode(t)
			n.addTenant(t, "acme")
			n.addDatabase(t, "acme", "orders", map[string]string{"o/1": "widget"})
			n.tenants.info = tc.info
			svc, _ := newSessionService(t, signer, n.store, n.store)

			id, _, err := svc.BeginTenantExport(ctx, tc.opts(t))
			require.NoError(t, err)
			sealed, _ := download(ctx, t, svc, id)
			bundle, err := DecodeTenantBundle(sealed)
			require.NoError(t, err)
			manifest, _, err := svc.openTenantBundle(ctx, bundle, "")
			require.NoError(t, err)
			assert.Equal(t, "acme", manifest.TenantID)
			assert.Equal(t, tc.want, manifest.TenantName)
			assert.Equal(t, string(tc.isolation), manifest.SourceIsolation)
		})
	}

	t.Run("a record that cannot be read", func(t *testing.T) {
		n := newTransferNode(t)
		n.store.Tenants = &unreadableTenants{tenantTransferTenants: n.tenants}
		svc, _ := newSessionService(t, signer, n.store, n.store)
		_, _, err := svc.BeginTenantExport(ctx, forged(t))
		require.ErrorIs(t, err, errTransferTest)
		requireNothingHeld(t, svc)
	})
	t.Run("a tenant without a record", func(t *testing.T) {
		n := newTransferNode(t)
		svc, _ := newSessionService(t, signer, n.store, n.store)
		_, _, err := svc.BeginTenantExport(ctx, forged(t))
		require.ErrorIs(t, err, tenant.ErrTenantNotFound)
		requireNothingHeld(t, svc)
	})
}
