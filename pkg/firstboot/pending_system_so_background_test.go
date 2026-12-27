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

package firstboot

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// blockingPINChecker holds SOPINCommitted until release closes, the way a
// linearizable read holds on a node whose cluster has no quorum yet.
type blockingPINChecker struct {
	entered chan struct{}
	release chan struct{}
	inner   SOPINChecker
}

func (b *blockingPINChecker) SOPINCommitted(ctx context.Context, tenantID string) (bool, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	select {
	case <-b.release:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	return b.inner.SOPINCommitted(ctx, tenantID)
}

func (b *blockingPINChecker) SOPINRecordMatches(ctx context.Context, tenantID, record string) (bool, error) {
	return b.inner.SOPINRecordMatches(ctx, tenantID, record)
}

func TestClearPendingSystemSOInBackground_DoesNotBlockTheCallerOnTheSOPINRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := newMemPendingAdminCertStore()
	users := newSOUsers()
	require.NoError(t, WriteIssuedSystemSOIfAny(ctx, soCeremonyCore(t), store, nil))
	so, err := PendingSystemSO(ctx, store)
	require.NoError(t, err)
	require.NotNil(t, so)
	_, err = users.CreateUser(ctx, &user.CreateUserRequest{Username: so.Username, TenantID: tenantid.System,
		RoleIDs: []string{role.SystemRoleID(tenantid.System, role.RoleNameSO)}})
	require.NoError(t, err)
	bindPendingSO(t, users, so)

	pins := &blockingPINChecker{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
		inner:   scriptedPINChecker{committed: true, matches: true},
	}
	returned := make(chan (<-chan struct{}), 1)
	go func() {
		returned <- ClearPendingSystemSOInBackground(ctx, store, users, pins, time.Millisecond, 3, discardLogger())
	}()

	var done <-chan struct{}
	select {
	case done = <-returned:
	case <-time.After(10 * time.Second):
		t.Fatal("the caller blocked on the SO PIN read")
	}
	select {
	case <-pins.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the background check never ran")
	}
	pending, err := PendingSystemSO(ctx, store)
	require.NoError(t, err)
	assert.NotNil(t, pending, "the record stays until the read answers")

	close(pins.release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the background check never finished")
	}
	assert.True(t, SystemSOConsumed(ctx, store), "an enrolled SO's record is consumed once the read answers")
}

func TestClearPendingSystemSOInBackground_RetriesUntilTheSOIsEnrolled(t *testing.T) {
	ctx := context.Background()
	store := newMemPendingAdminCertStore()
	users := newSOUsers()
	require.NoError(t, WriteIssuedSystemSOIfAny(ctx, soCeremonyCore(t), store, nil))
	so, err := PendingSystemSO(ctx, store)
	require.NoError(t, err)
	require.NotNil(t, so)
	_, err = users.CreateUser(ctx, &user.CreateUserRequest{Username: so.Username, TenantID: tenantid.System,
		RoleIDs: []string{role.SystemRoleID(tenantid.System, role.RoleNameSO)}})
	require.NoError(t, err)
	bindPendingSO(t, users, so)

	// A failing check is retried, and a bounded run that never succeeds
	// keeps the record for the next start.
	done := ClearPendingSystemSOInBackground(ctx, store, users,
		scriptedPINChecker{committedErr: errBranchFault}, time.Millisecond, 3, discardLogger())
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("bounded retries never ended")
	}
	assert.False(t, SystemSOConsumed(ctx, store))

	done = ClearPendingSystemSOInBackground(ctx, store, users,
		scriptedPINChecker{committed: true, matches: true}, time.Millisecond, 3, discardLogger())
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the background check never finished")
	}
	assert.True(t, SystemSOConsumed(ctx, store))
}

func TestClearPendingSystemSOInBackground_StopsOnUnverifiedAndCancel(t *testing.T) {
	ctx := context.Background()
	store := newMemPendingAdminCertStore()
	users := newSOUsers()
	require.NoError(t, WriteIssuedSystemSOIfAny(ctx, soCeremonyCore(t), store, nil))
	so, err := PendingSystemSO(ctx, store)
	require.NoError(t, err)
	require.NotNil(t, so)
	_, err = users.CreateUser(ctx, &user.CreateUserRequest{Username: so.Username, TenantID: tenantid.System,
		RoleIDs: []string{role.SystemRoleID(tenantid.System, role.RoleNameSO)}})
	require.NoError(t, err)
	bindPendingSO(t, users, so)

	wait := func(done <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal(what)
		}
	}

	// A committed PIN that is not the record's is never retried: with
	// attempts left and an hour between them, only the unverified stop
	// ends the run in time.
	wait(ClearPendingSystemSOInBackground(ctx, store, users,
		scriptedPINChecker{committed: true, matches: false}, time.Hour, 5, nil),
		"an unverified SO was retried")
	assert.False(t, SystemSOConsumed(ctx, store))

	// A non-positive attempt count runs one attempt and ends.
	wait(ClearPendingSystemSOInBackground(ctx, store, users,
		scriptedPINChecker{committedErr: errBranchFault}, time.Hour, 0, nil),
		"a non-positive attempt count was retried")
	assert.False(t, SystemSOConsumed(ctx, store))

	// A cancelled context ends the wait between attempts.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	wait(ClearPendingSystemSOInBackground(cctx, store, users,
		scriptedPINChecker{committedErr: errBranchFault}, time.Hour, 5, discardLogger()),
		"a cancelled context did not stop the retries")
	assert.False(t, SystemSOConsumed(ctx, store))
}

func TestSystemSOHandoffPendingError_Error(t *testing.T) {
	err := error(&SystemSOHandoffPendingError{})
	assert.Contains(t, err.Error(), "system SO record is not durable")
}
