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
	"log/slog"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// This file is the unattended unseal (plan 2574 slice 2): a sealed barrier
// whose owner names a key reference is opened through this node's key
// provider with no call from anyone. TenantBarrierSelfInit runs it whenever
// the node's init watcher hands it the barrier's verified statement again.

// The wait between two unattended requests for one barrier doubles from
// unattendedRetryMin with each failure, up to unattendedRetryMax.
const (
	unattendedRetryMin = time.Second
	unattendedRetryMax = time.Minute
)

// unattendedUnseals keeps each barrier's place in its own retries, so one the
// provider refuses holds up no other. The zero value is ready to use.
type unattendedUnseals struct {
	mu       sync.Mutex
	barriers map[string]*unattendedRetry
	// now is the time the waits are measured at; nil is time.Now.
	now func() time.Time
}

// unattendedRetry is one barrier's: whether a request is in flight, and after
// how many failures for epoch the next one may be made.
type unattendedRetry struct {
	epoch    uint64
	inFlight bool
	failures int
	next     time.Time
}

func (u *unattendedUnseals) clock() time.Time {
	if u.now != nil {
		return u.now()
	}
	return time.Now()
}

// begin reports whether tenantID's barrier may be asked about now, and marks
// the request in flight. A statement with another epoch waits for nothing.
func (u *unattendedUnseals) begin(tenantID string, epoch uint64) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	r, ok := u.barriers[tenantID]
	if !ok {
		if u.barriers == nil {
			u.barriers = make(map[string]*unattendedRetry)
		}
		r = &unattendedRetry{epoch: epoch}
		u.barriers[tenantID] = r
	}
	if r.inFlight {
		return false
	}
	if r.epoch != epoch {
		r.epoch, r.failures, r.next = epoch, 0, time.Time{}
	}
	if u.clock().Before(r.next) {
		return false
	}
	r.inFlight = true
	return true
}

// end settles the request begin marked: a failure sets the next wait, and
// anything else forgets the earlier ones.
func (u *unattendedUnseals) end(tenantID string, failed bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	r, ok := u.barriers[tenantID]
	if !ok {
		return
	}
	if !failed {
		delete(u.barriers, tenantID)
		return
	}
	r.inFlight = false
	r.failures++
	wait := unattendedRetryMax
	if shift := r.failures - 1; shift < 6 {
		wait = min(unattendedRetryMin<<shift, unattendedRetryMax)
	}
	r.next = u.clock().Add(wait)
}

// retryNow drops the wait of tenantID's barrier, or of every barrier when
// tenantID is empty. A request in flight stays the only one.
func (u *unattendedUnseals) retryNow(tenantID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for id, r := range u.barriers {
		if tenantID == "" || id == tenantID {
			r.failures, r.next = 0, time.Time{}
		}
	}
}

// holdsRootKey reports whether this node holds tenantID's barrier with its
// root key made. A store that cannot be read is an error.
func (s *TenantService) holdsRootKey(ctx context.Context, tenantID string) (bool, error) {
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		if errors.Is(err, seal.ErrTenantNotFound) {
			return false, nil
		}
		return false, &BarrierError{TenantID: tenantID, Op: "unseal", Err: err}
	}
	err = requireNoRootKey(ctx, tenantID, tb)
	if errors.Is(err, seal.ErrAlreadyInitialized) {
		return true, nil
	}
	return false, err
}

// unsealUnattended opens tenantID's sealed barrier through its key provider,
// with no caller. The provider is not asked for a barrier that is open, that
// a cluster seal or its owner's seal keeps sealed, that is being asked about,
// or that waits after a failure: all answer nil. An owner-seal record that
// cannot be read, a refusal and an unavailable provider leave the barrier
// sealed and are returned; the next poll asks again once the wait is over.
//
// The barrier-ready hook is not run, as TenantBarrierSelfInit does not: this
// node has no caller to run it as.
func (s *TenantService) unsealUnattended(ctx context.Context, tenantID string, epoch uint64) error {
	if s.registry.SystemBarrier().IsSealed() {
		return nil
	}
	st, err := s.registry.TenantStatus(tenantID)
	if err != nil {
		return &BarrierError{TenantID: tenantID, Op: "unseal", Err: err}
	}
	if !st.Sealed || s.clusterSealRefuses(tenantID) {
		return nil
	}
	// The count is taken before the record is read: an owner seal between
	// the two is seen by one or the other.
	req := &unsealRequest{unattended: true, seals: s.ownerIntents.generation(tenantID)}
	if sealed, err := s.ownerSealed(ctx, tenantID); err != nil || sealed {
		return err
	}
	if !s.unattended.begin(tenantID, epoch) {
		return nil
	}
	err = s.openUnattended(ctx, tenantID, req)
	s.unattended.end(tenantID, err != nil)
	return err
}

// openUnattended asks the provider and applies its release, unless the owner
// or the cluster sealed the barrier meanwhile.
func (s *TenantService) openUnattended(ctx context.Context, tenantID string, req *unsealRequest) error {
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return err
	}
	defer req.release()
	err = s.unsealBarrier(ctx, info, req)
	switch {
	case errors.Is(err, errStaysSealed), errors.Is(err, seal.ErrAlreadyUnsealed):
		return nil
	case err != nil:
		return err
	}
	// A cluster seal another node recorded is applied here by the monitor,
	// which takes no owner lock: one that landed as the key was applied
	// closes the barrier again.
	if s.clusterSealRefuses(tenantID) {
		if err := s.registry.SealTenant(tenantID); err != nil {
			return &BarrierError{TenantID: tenantID, Op: "seal", Err: err}
		}
		return nil
	}
	s.logger.Info("tenant barrier unsealed by its key provider", slog.String("tenant_id", tenantID))
	return nil
}
