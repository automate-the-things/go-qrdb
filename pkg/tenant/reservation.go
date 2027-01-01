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
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/retry"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

const (
	// maxOpenReservations bounds a tenant's open reservations, and the lapsed
	// ones its record remembers: the record is one value that every write
	// replaces.
	maxOpenReservations = 64

	// maxReservationAttempts bounds how many times one call reads the record
	// and tries to commit over it.
	maxReservationAttempts = 32

	// maxHolderBytes bounds the kind and the id of a holder.
	maxHolderBytes = 256

	// reservationQuestionTimeout bounds one question to an owner.
	reservationQuestionTimeout = 30 * time.Second
)

// reservationBackoff is the random wait after a lost write. It grows with the
// attempts, so that many creates of one tenant spread out.
var reservationBackoff = &retry.ExponentialBackoff{
	InitialDelay: 2 * time.Millisecond,
	MaxDelay:     250 * time.Millisecond,
	Multiplier:   2,
	Jitter:       1,
}

// ReservationHolder names the resource an amount is reserved for. Kind is the
// name of the layer that creates the resource, one dot and a kind of its own
// ("quicbaas.unit"); ID is the resource's id within that kind. Every member
// that names the same holder means the same resource.
type ReservationHolder struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// owner returns the layer the holder belongs to, empty for a kind without one.
func (h ReservationHolder) owner() string {
	owner, kind, found := strings.Cut(h.Kind, ".")
	if !found || kind == "" {
		return ""
	}
	return owner
}

// check refuses a holder that names no resource.
func (h ReservationHolder) check() error {
	switch {
	case h.owner() == "":
		return &InvalidReservationError{Field: "holder kind", Reason: "it is a layer's name, a dot and a kind"}
	case h.ID == "":
		return &InvalidReservationError{Field: "holder id", Reason: "it is empty"}
	case len(h.Kind) > maxHolderBytes, len(h.ID) > maxHolderBytes:
		return &InvalidReservationError{Field: "holder", Reason: "its kind or its id is too long"}
	}
	return nil
}

// reservationState is what has become of a reservation.
type reservationState string

const (
	// reservationOpen counts against the limits and waits for its resource.
	reservationOpen reservationState = "open"
	// reservationCommitted is use: its amounts are in Quotas.CurrentLayers.
	reservationCommitted reservationState = "committed"
	// reservationLapsed was given back. It counts for nothing, and is kept so
	// that a commit that comes after it is refused.
	reservationLapsed reservationState = "lapsed"
)

// reservation is one holder's line on the tenant's record.
type reservation struct {
	ReservationHolder
	State reservationState `json:"state"`
	// Amounts is by dimension name. A committed reservation has those alone
	// whose use is stored on the record.
	Amounts map[string]int64 `json:"amounts,omitempty"`
	// Until is when an open reservation counts as abandoned.
	Until time.Time `json:"until,omitzero"`
}

// reservationRecords is what each tenant service contributes to Reservations.
type reservationRecords interface {
	tenantRecordReader
	deploymentQuotas
	// reservable returns the dimensions of the deployment.
	reservable() *quota.Registry
	planRecordActive() error
	// recordSwapper returns the store's compare-and-swap, nil if it has none.
	recordSwapper() tenantRecordSwapper
	// recordKeys returns the key of every tenant's record.
	recordKeys(ctx context.Context) ([]string, error)
}

var (
	_ reservationRecords = (*TenantService)(nil)
	_ reservationRecords = (*kvTenantService)(nil)
)

// planRecordActive returns why the record cannot hold a reservation yet, nil
// once every member keeps one it reads.
func (p *planRecord) planRecordActive() error {
	if p.planRecordRequired == nil {
		return nil
	}
	return p.planRecordRequired()
}

func (p *planRecord) reservable() *quota.Registry { return p.registry() }

func (s *TenantService) recordSwapper() tenantRecordSwapper {
	swapper, _ := s.store.(tenantRecordSwapper)
	return swapper
}

func (s *TenantService) recordKeys(ctx context.Context) ([]string, error) {
	return s.store.List(ctx, metadataPrefix)
}

// Reservations holds a tenant to the limits of the layers above go-qrdb. A
// layer that creates a resource reserves its amounts before the create,
// commits them once the resource exists, and releases them when the create
// failed or the resource is gone. Everything is on the tenant's one record and
// committed by compare-and-swap, so any member may commit or release what
// another reserved. It is safe for concurrent use.
type Reservations struct {
	records reservationRecords
	logger  *slog.Logger

	mu     sync.RWMutex
	exists map[string]func(ctx context.Context, tenantID string, holder ReservationHolder) (bool, error)
}

// NewReservations returns the reservations on the records of svc, which is a
// tenant service of this package; any other is refused with
// ErrTenantUpdateNotAtomic. A nil logger logs to slog.Default.
func NewReservations(svc TenantServicer, logger *slog.Logger) (*Reservations, error) {
	records, ok := svc.(reservationRecords)
	if !ok {
		return nil, ErrTenantUpdateNotAtomic
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Reservations{
		records: records,
		logger:  logger,
		exists:  map[string]func(context.Context, string, ReservationHolder) (bool, error){},
	}, nil
}

// RegisterExists gives the question that settles the abandoned reservations of
// owner's holders: whether the resource exists. It answers with an error
// whenever it does not know, and returns once its context ends. An owner has
// one question; without one, its abandoned reservations stay and count.
func (r *Reservations) RegisterExists(owner string, exists func(ctx context.Context, tenantID string, holder ReservationHolder) (bool, error)) error {
	if owner == "" || strings.Contains(owner, ".") || exists == nil {
		return &InvalidReservationError{Field: "owner", Reason: "a question needs the name of a layer and a function"}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, registered := r.exists[owner]; registered {
		return &InvalidReservationError{Field: "owner", Reason: "it has a question already"}
	}
	r.exists[owner] = exists
	return nil
}

// Reserve holds amounts, by the name of a layer's dimension, for holder until
// it is committed or released. All of them are checked and stored in one
// write, or none is. A call repeated for a holder with an open reservation
// replaces it and counts once, and one for a holder with committed use on the
// record changes nothing. A committed use that is counted has left the record,
// so a call for its holder is a new reservation.
//
// A reservation neither committed nor released after within is settled by its
// owner's question (RegisterExists). Where a limit is -1 nothing is reserved
// for it, and with no other limit nothing is written.
//
// An amount that does not fit is refused with *QuotaExceededError, a use that
// cannot be counted with *quota.CountUnavailableError, a reservation beyond
// the open ones a tenant may have with *TooManyReservationsError, and a call
// that kept losing to other writers of the record with *ConcurrentUpdateError.
func (r *Reservations) Reserve(ctx context.Context, tenantID string, holder ReservationHolder, amounts map[string]int64, within time.Duration) error {
	if err := r.checkReserve(holder, amounts, within); err != nil {
		return err
	}
	return r.write(ctx, tenantID, func(info *TenantInfo) (bool, error) {
		return r.reserve(ctx, info, holder, amounts, within)
	})
}

// Commit turns holder's reservation into use. Call it once the resource
// exists: from then on a dimension with a count is counted, and the use of any
// other is stored on the record until Release. A commit of a holder with
// nothing open, one committed before or one whose limits were all -1, changes
// nothing. One that was given back is refused with *ReservationLapsedError:
// the resource has no place under the limit, and its creator removes it or
// reserves again.
func (r *Reservations) Commit(ctx context.Context, tenantID string, holder ReservationHolder) error {
	if err := holder.check(); err != nil {
		return err
	}
	return r.write(ctx, tenantID, func(info *TenantInfo) (bool, error) {
		i := holderIndex(info, holder)
		if i < 0 {
			return false, nil
		}
		switch info.Reservations[i].State {
		case reservationOpen:
			r.commit(info, i)
			return true, nil
		case reservationLapsed:
			return false, &ReservationLapsedError{TenantID: tenantID, Holder: holder}
		default:
			return false, nil
		}
	})
}

// Release gives back what holder has reserved, or the use it committed. Call
// it once the create has failed for good or the resource is gone. A holder
// with neither has nothing to give back, and nothing is written.
func (r *Reservations) Release(ctx context.Context, tenantID string, holder ReservationHolder) error {
	if err := holder.check(); err != nil {
		return err
	}
	return r.write(ctx, tenantID, func(info *TenantInfo) (bool, error) {
		i := holderIndex(info, holder)
		if i < 0 || info.Reservations[i].State == reservationLapsed {
			return false, nil
		}
		if held := info.Reservations[i]; held.State == reservationCommitted {
			for name, amount := range held.Amounts {
				addLayerUse(info, name, -amount)
			}
		}
		info.Reservations = slices.Delete(info.Reservations, i, i+1)
		return true, nil
	})
}

// Run settles the abandoned reservations of every tenant until ctx ends, in
// passes about interval apart. Every member runs it, each at times of its own.
func (r *Reservations) Run(ctx context.Context, interval time.Duration) {
	// Between half of interval and one and a half.
	wait := &retry.ConstantBackoff{Delay: interval + interval/2, Jitter: 2.0 / 3}
	for pause(ctx, wait.Next(0)) == nil {
		r.sweep(ctx, time.Now())
	}
}

// checkReserve refuses a reservation no record could make valid.
func (r *Reservations) checkReserve(holder ReservationHolder, amounts map[string]int64, within time.Duration) error {
	if err := holder.check(); err != nil {
		return err
	}
	if within <= 0 {
		return &InvalidReservationError{Field: "time", Reason: "it is not positive"}
	}
	if len(amounts) == 0 {
		return &InvalidReservationError{Field: "amounts", Reason: "there are none"}
	}
	for _, name := range slices.Sorted(maps.Keys(amounts)) {
		d, registered := r.records.reservable().Lookup(name)
		switch {
		case !registered:
			return &quota.UnknownDimensionError{Name: name}
		case !strings.Contains(name, "."):
			return &quota.DimensionNameError{Name: name, Reason: "go-qrdb enforces its own limits itself"}
		case d.Kind != quota.DimensionQuota:
			return &quota.DimensionNameError{Name: name, Reason: "the dimension is a " + string(d.Kind)}
		case d.PerItem:
			return &quota.DimensionNameError{Name: name, Reason: "its limit is on one item and has no use"}
		case amounts[name] <= 0:
			return &InvalidReservationError{Field: "amounts", Reason: "the amount of " + name + " is not positive"}
		}
	}
	return nil
}

// reserve is Reserve's change of info, the record as committed. The record was
// read before any count is taken: a resource leaves its reservation only after
// it exists, so each is in the count, on the record, or in both.
func (r *Reservations) reserve(ctx context.Context, info *TenantInfo, holder ReservationHolder, amounts map[string]int64, within time.Duration) (bool, error) {
	registry := r.records.reservable()
	values := r.records.ResolveQuotas(info).Layers
	limits := make(map[string]int64, len(amounts))
	for name := range amounts {
		limit, set := values[name]
		if !set {
			d, _ := registry.Lookup(name)
			limit = d.Default
		}
		if limit >= 0 {
			limits[name] = limit
		}
	}
	names := slices.Sorted(maps.Keys(limits))
	if len(names) == 0 {
		return false, nil
	}

	var held reservation
	at := holderIndex(info, holder)
	if at >= 0 {
		held = info.Reservations[at]
	}
	if held.State == reservationCommitted {
		for _, name := range names {
			if !r.counted(name) && amounts[name] > held.Amounts[name] {
				return false, &InvalidReservationError{
					Field:  "amounts",
					Reason: "the holder has less of " + name + " committed; growth is reserved by a holder of its own",
				}
			}
		}
		return false, nil
	}

	if err := r.records.planRecordActive(); err != nil {
		return false, err
	}
	open := 0
	reserved := make(map[string]int64, len(names))
	for i, other := range info.Reservations {
		if i == at || other.State != reservationOpen {
			continue
		}
		open++
		for name, amount := range other.Amounts {
			reserved[name] = addUse(reserved[name], amount)
		}
	}
	if open >= maxOpenReservations {
		return false, &TooManyReservationsError{TenantID: info.ID, Limit: maxOpenReservations}
	}

	next := reservation{
		ReservationHolder: holder,
		State:             reservationOpen,
		Amounts:           make(map[string]int64, len(names)),
		Until:             time.Now().UTC().Add(within),
	}
	for _, name := range names {
		next.Amounts[name] = amounts[name]
		if held.State == reservationOpen && amounts[name] <= held.Amounts[name] {
			continue
		}
		use, err := registry.Use(ctx, info.ID, name, layerUse(info, name))
		if err != nil {
			return false, err
		}
		if use = addUse(use, reserved[name]); amounts[name] > limits[name]-use {
			return false, &QuotaExceededError{
				TenantID: info.ID,
				Resource: name,
				Current:  use,
				Delta:    amounts[name],
				Limit:    limits[name],
			}
		}
	}
	if at >= 0 {
		info.Reservations[at] = next
	} else {
		info.Reservations = append(info.Reservations, next)
	}
	return true, nil
}

// commit turns the open reservation at i into use. A counted dimension leaves
// the record, since its count has the resource; a reservation with no other
// leaves with it.
func (r *Reservations) commit(info *TenantInfo, i int) {
	held := &info.Reservations[i]
	maps.DeleteFunc(held.Amounts, func(name string, _ int64) bool { return r.counted(name) })
	if len(held.Amounts) == 0 {
		info.Reservations = slices.Delete(info.Reservations, i, i+1)
		return
	}
	for name, amount := range held.Amounts {
		addLayerUse(info, name, amount)
	}
	held.State, held.Until = reservationCommitted, time.Time{}
}

// counted reports whether the use of the dimension is counted by its owner,
// and so not stored on the record.
func (r *Reservations) counted(name string) bool {
	d, _ := r.records.reservable().Lookup(name)
	return d.Count != nil
}

// sweep asks for every open reservation past its time whether its resource
// exists, and settles it by the answer.
func (r *Reservations) sweep(ctx context.Context, now time.Time) {
	r.mu.RLock()
	questions := len(r.exists)
	r.mu.RUnlock()
	if questions == 0 {
		return
	}
	keys, err := r.records.recordKeys(ctx)
	if err != nil {
		r.warn(ctx, "abandoned reservations not settled: the tenants cannot be listed", err)
		return
	}
	for _, key := range keys {
		tenantID := strings.TrimPrefix(key, metadataPrefix)
		_, info, err := r.records.readTenantRecord(ctx, tenantID)
		if errors.Is(err, ErrTenantNotFound) {
			continue
		}
		if err != nil {
			r.warn(ctx, "abandoned reservations not settled: the tenant cannot be read", err, slog.String("tenant_id", tenantID))
			continue
		}
		for _, held := range info.Reservations {
			if held.State != reservationOpen || held.Until.After(now) {
				continue
			}
			if err := r.settle(ctx, tenantID, held); err != nil {
				r.warn(ctx, "abandoned reservation stays: it could not be settled", err,
					slog.String("tenant_id", tenantID), slog.String("kind", held.Kind), slog.String("id", held.ID))
			}
		}
	}
}

// settle gives held back when its owner answers that the resource does not
// exist, and commits it when it does. The write applies only to the
// reservation the question was asked about: one committed, released or renewed
// since is left as it is.
func (r *Reservations) settle(ctx context.Context, tenantID string, held reservation) error {
	r.mu.RLock()
	ask := r.exists[held.owner()]
	r.mu.RUnlock()
	if ask == nil {
		return nil
	}
	askCtx, cancel := context.WithTimeout(ctx, reservationQuestionTimeout)
	exists, err := ask(askCtx, tenantID, held.ReservationHolder)
	cancel()
	if err != nil {
		return err
	}
	return r.write(ctx, tenantID, func(info *TenantInfo) (bool, error) {
		i := holderIndex(info, held.ReservationHolder)
		if i < 0 || info.Reservations[i].State != reservationOpen || !info.Reservations[i].Until.Equal(held.Until) {
			return false, nil
		}
		if exists {
			r.commit(info, i)
		} else {
			lapse(info, i)
		}
		return true, nil
	})
}

// lapse gives the open reservation at i back. It moves to the end, and the
// oldest lapsed one goes when there are more than the record remembers.
func lapse(info *TenantInfo, i int) {
	holder := info.Reservations[i].ReservationHolder
	info.Reservations = append(slices.Delete(info.Reservations, i, i+1),
		reservation{ReservationHolder: holder, State: reservationLapsed})
	isLapsed := func(held reservation) bool { return held.State == reservationLapsed }
	lapsed := 0
	for _, held := range info.Reservations {
		if isLapsed(held) {
			lapsed++
		}
	}
	if lapsed > maxOpenReservations {
		oldest := slices.IndexFunc(info.Reservations, isLapsed)
		info.Reservations = slices.Delete(info.Reservations, oldest, oldest+1)
	}
}

// write applies change to the tenant's record and commits it over the record
// it read. A lost write waits a random time and applies change to what was
// committed in between. A change that reports false leaves the record alone.
func (r *Reservations) write(ctx context.Context, tenantID string, change func(info *TenantInfo) (bool, error)) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	for attempt := range maxReservationAttempts {
		if attempt > 0 {
			if err := pause(ctx, reservationBackoff.Next(attempt-1)); err != nil {
				return err
			}
		}
		read, info, err := r.records.readTenantRecord(ctx, tenantID)
		if err != nil {
			return err
		}
		if changed, err := change(info); err != nil || !changed {
			return err
		}
		info.UpdatedAt = time.Now().UTC()
		next, err := json.Marshal(info)
		if err != nil {
			return &StoreError{Op: "marshal", Err: err}
		}
		swapper := r.records.recordSwapper()
		if swapper == nil {
			return ErrTenantUpdateNotAtomic
		}
		swapped, err := swapper.CompareAndSwap(ctx, metadataPrefix+tenantID, read, next)
		if errors.Is(err, seal.ErrGuardedSwapUnsupported) {
			return ErrTenantUpdateNotAtomic
		}
		if err != nil {
			return newStoreError("put", err)
		}
		if swapped {
			return nil
		}
	}
	return &ConcurrentUpdateError{TenantID: tenantID, Attempts: maxReservationAttempts}
}

// warn logs a fault of the sweep, which the next pass meets again. A sweep that
// is being stopped has none.
func (r *Reservations) warn(ctx context.Context, msg string, err error, attrs ...any) {
	if ctx.Err() == nil {
		r.logger.Warn("tenant: "+msg, append(attrs, slog.Any("error", err))...)
	}
}

// pause waits for d, or returns ctx's error once it ends.
func pause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// holderIndex returns the index of holder's line on the record, -1 for none.
func holderIndex(info *TenantInfo, holder ReservationHolder) int {
	return slices.IndexFunc(info.Reservations, func(held reservation) bool {
		return held.ReservationHolder == holder
	})
}

// layerUse returns the use of the dimension stored on the record.
func layerUse(info *TenantInfo, name string) int64 {
	if info.Quotas == nil {
		return 0
	}
	return info.Quotas.CurrentLayers[name]
}

// addLayerUse adds amount, which may be negative, to the use stored on the
// record. A use of nothing leaves no line.
func addLayerUse(info *TenantInfo, name string, amount int64) {
	if info.Quotas == nil {
		info.Quotas = &quota.Quotas{}
	}
	use := info.Quotas.CurrentLayers[name]
	if amount < 0 {
		use = max(use+amount, 0)
	} else {
		use = addUse(use, amount)
	}
	if use == 0 {
		delete(info.Quotas.CurrentLayers, name)
		return
	}
	if info.Quotas.CurrentLayers == nil {
		info.Quotas.CurrentLayers = map[string]int64{}
	}
	info.Quotas.CurrentLayers[name] = use
}

// addUse returns the sum of two uses, at most the largest number there is.
func addUse(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}
