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

package rowlock

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Session is the lock lease of one client session -- one SQL connection --
// shared by the owners of its successive transactions.
//
// Binding each transaction's records to a lease of its own cost a lease
// grant before its first lock and a revoke after its last: two Raft
// proposals on every pessimistic autocommit statement, whatever it locked.
// A session instead keeps one lease per store it locks in, renewed while the
// session lives, and each owner deletes its own records when it is released.
// What the lease is for is unchanged: it is the session's liveness, so a
// session whose process dies stops renewing and every record it still holds
// goes with the lease when it expires.
//
// A lease no owner has used for one lease TTL is revoked, so an idle or
// abandoned session holds nothing and renews nothing. Close revokes every
// lease at once, for the session's end.
//
// A Session is safe for concurrent use.
type Session struct {
	mu     sync.Mutex
	leases map[string]*sessionLease // by lock-table scope
	now    func() time.Time
}

// sessionLease is one lease of a session: the lease every record its owners
// write in one store is bound to.
type sessionLease struct {
	table *Table
	id    int64

	// users counts owners using the lease, and idleSince is when it last
	// fell to zero; both guarded by Session.mu.
	users     int
	idleSince time.Time

	// lost is set once the lease may no longer be used: it ended, or the
	// session retired it. No owner may rely on records bound to it.
	lost atomic.Bool

	// ended is set once the lease is KNOWN to be gone -- a revoke
	// succeeded, or the store reported it not found -- so every record
	// bound to it went with it. A lease that is lost but not ended (its
	// revoke failed) still holds its records; their owners delete them.
	ended atomic.Bool

	stop    context.CancelFunc
	stopped chan struct{}
}

// NewSession returns a session holding no lease.
func NewSession() *Session {
	return &Session{leases: make(map[string]*sessionLease), now: time.Now}
}

// NewOwner returns an owner for one transaction of the session: a fresh
// identity whose records are bound to the session's lease.
func (s *Session) NewOwner() *Owner {
	return newOwner(s)
}

// acquire returns the session's lease in t's store, granting one first if
// the session holds no live one there, and counts one more user of it.
//
// The grant -- a Raft proposal -- is made without holding the session's
// lock, so the session's other owners, its keepalives and its Close are
// never held up behind it. Two owners granting at once both succeed; the
// first to install its lease keeps it, and the other's is revoked.
func (s *Session) acquire(ctx context.Context, t *Table) (*sessionLease, error) {
	if l := s.use(t.scope); l != nil {
		return l, nil
	}
	granted, err := t.deps.Lease.Grant(ctx, t.leaseTTL)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if l := s.leases[t.scope]; l != nil && !l.lost.Load() {
		l.users++
		s.mu.Unlock()
		_ = revoke(ctx, &sessionLease{table: t, id: granted.ID})
		return l, nil
	}
	kctx, stop := context.WithCancel(context.Background())
	l := &sessionLease{table: t, id: granted.ID, users: 1, stop: stop, stopped: make(chan struct{})}
	s.leases[t.scope] = l
	s.mu.Unlock()
	go s.keepalive(kctx, l)
	return l, nil
}

// use counts one more user of the session's live lease in scope and
// returns it, or nil when the session holds none there.
func (s *Session) use(scope string) *sessionLease {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.leases[scope]
	if l == nil || l.lost.Load() {
		return nil
	}
	l.users++
	return l
}

// release drops one user of l. clean reports whether the owner deleted every
// record it had to. When it could not, the lease is retired -- revoked,
// which deletes every record still bound to it -- rather than kept: a record
// its owner failed to delete would otherwise outlive the owner for as long
// as the session renews the lease, instead of for at most its TTL. A lease
// found lost is retired too, so the next owner is granted a live one.
func (s *Session) release(ctx context.Context, l *sessionLease, clean bool) error {
	s.mu.Lock()
	l.users--
	if l.users == 0 {
		l.idleSince = s.now()
	}
	retired := false
	if !clean || l.lost.Load() {
		retired = s.retireLocked(l)
	}
	s.mu.Unlock()
	if !retired {
		return nil
	}
	l.stop()
	<-l.stopped
	return revoke(ctx, l)
}

// Close revokes every lease the session holds, deleting every record still
// bound to them. It is the session's end. Every owner still on one of those
// leases finds it lost: its next lock request fails with *LockLostError,
// and its Release has nothing left to delete. The session may be used again
// afterwards, and grants a new lease when it next locks.
func (s *Session) Close(ctx context.Context) error {
	s.mu.Lock()
	leases := make([]*sessionLease, 0, len(s.leases))
	for _, l := range s.leases {
		if s.retireLocked(l) {
			leases = append(leases, l)
		}
	}
	s.mu.Unlock()

	var errs []error
	for _, l := range leases {
		l.stop()
		<-l.stopped
		errs = append(errs, revoke(ctx, l))
	}
	return errors.Join(errs...)
}

// retireLocked marks l lost -- before anything else, so no owner on it can
// go on believing its records exist -- and removes it from the session, so
// the next acquire in its store grants a fresh lease. It reports whether
// this call detached it, i.e. whether the caller is the one to stop and
// revoke it. Callers hold s.mu.
func (s *Session) retireLocked(l *sessionLease) bool {
	l.lost.Store(true)
	if s.leases[l.table.scope] != l {
		return false
	}
	delete(s.leases, l.table.scope)
	return true
}

// keepalive renews l every third of its TTL until it is stopped, found lost,
// or idle -- unused for a whole TTL -- in which case it is revoked here.
func (s *Session) keepalive(ctx context.Context, l *sessionLease) {
	defer close(l.stopped)
	ttl := time.Duration(l.table.leaseTTL) * time.Second
	ticker := time.NewTicker(ttl / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		s.mu.Lock()
		idle := l.users == 0 && s.now().Sub(l.idleSince) >= ttl && s.retireLocked(l)
		s.mu.Unlock()
		if idle {
			// Nothing is bound to an idle lease; revoking it is cleanup.
			// The keepalive context is the lease's own and is not done.
			_ = revoke(ctx, l)
			return
		}

		if _, err := l.table.deps.Lease.KeepAlive(ctx, l.id); err != nil {
			var gone *service.LeaseNotFoundError
			if errors.As(err, &gone) {
				l.ended.Store(true)
				s.mu.Lock()
				s.retireLocked(l)
				s.mu.Unlock()
				return
			}
			// A transient failure (a leader change, a slow quorum) is
			// retried on the next tick; two misses still leave a third of
			// the TTL.
		}
	}
}

// revoke revokes l, detached from ctx's cancellation and bounded by
// releaseTimeout: the paths that revoke -- a dropped connection, a statement
// past its deadline -- are exactly the ones whose context is already done.
// A lease already gone is not an error.
func revoke(ctx context.Context, l *sessionLease) error {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	if err := l.table.deps.Lease.Revoke(rctx, l.id); err != nil {
		var gone *service.LeaseNotFoundError
		if !errors.As(err, &gone) {
			return err
		}
	}
	l.ended.Store(true)
	return nil
}
