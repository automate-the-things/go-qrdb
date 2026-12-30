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

package seed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

// LedgerKey is the cluster-wide key the seed claim is held under.
const LedgerKey = "firstboot-seed"

// Ledger is the cluster-wide store the seed claim lives in: the node's
// replicated system KV on raft, its local one standalone. Every write after
// the claim is a compare-and-swap against the record this run last wrote, so
// a claimant never overwrites a claim another claimant changed.
type Ledger interface {
	// PutIfAbsent atomically stores value under key only if key is absent.
	PutIfAbsent(ctx context.Context, key string, value []byte) (stored bool, err error)
	Get(ctx context.Context, key string) ([]byte, error)
	// CompareAndSwap atomically replaces key's value with next only when
	// its stored value still equals expected.
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (swapped bool, err error)
	// CompareAndDelete atomically removes key only when its stored value
	// still equals expected.
	CompareAndDelete(ctx context.Context, key string, expected []byte) (deleted bool, err error)
}

// Initialised is implemented by a Target that can tell whether the cluster
// was initialised without a seed. Apply asks it only when it takes a fresh
// claim, and refuses the seed with ClusterInitialisedError when it names
// any tenant.
type Initialised interface {
	// InitialisedTenants returns the tenants the cluster already serves,
	// other than the system tenant.
	InitialisedTenants(ctx context.Context) ([]string, error)
}

// ItemKind names what a seed item creates.
type ItemKind string

// Item kinds, in apply order within a tenant.
const (
	KindTenant     ItemKind = "tenant"
	KindRole       ItemKind = "role"
	KindAssignment ItemKind = "assignment"
	KindDatabase   ItemKind = "database"
)

// Item identifies one write of a seed, for the journal and for Remove.
type Item struct {
	Kind   ItemKind `json:"kind"`
	Tenant string   `json:"tenant"`
	// Name is the role or database name, or the assignee's username.
	Name string `json:"name,omitempty"`
	// Role is the assigned role of a KindAssignment item.
	Role string `json:"role,omitempty"`
}

func (i Item) String() string {
	s := string(i.Kind) + " " + i.Tenant
	if i.Name != "" {
		s += "/" + i.Name
	}
	if i.Role != "" {
		s += "=" + i.Role
	}
	return s
}

// Prober is implemented by a Target that can tell whether an item exists.
// Apply probes an item before it journals it: one that already exists is
// journalled as existing ahead of its Ensure, so neither a rollback nor a
// resumed claim ever takes it for the seed's own.
type Prober interface {
	Exists(ctx context.Context, item Item) (bool, error)
}

// ExistedError is implemented by an Ensure error about an item that existed
// before the call, such as one that differs from the seed or that another
// writer created first. ItemExisted reports true for such an error; Apply
// then never removes the item.
type ExistedError interface {
	error
	ItemExisted() bool
}

func itemExisted(err error) bool {
	var e ExistedError
	return errors.As(err, &e) && e.ItemExisted()
}

// Target performs the writes of a seed. Each Ensure call is idempotent: it
// reports created=false, with a nil error, when the item already exists as
// the seed describes it, and an error that reports ItemExisted (ExistedError)
// when the item exists but the call cannot accept it. Remove deletes an item and reports nil when it is
// already absent; removing a tenant removes its first Admin.
type Target interface {
	// EnsureTenant creates the tenant with its first Admin bound by the
	// presented certificate or by the certificate issued for the CSR,
	// which it returns (nil for a presented certificate or an existing
	// tenant). It returns a nil error only once the tenant is active: a
	// tenant a crashed run of this seed left half made is finished, or
	// refused with an error that does not report ItemExisted, so that the
	// rollback removes it. A tenant the seed did not create is refused with
	// one that does.
	EnsureTenant(ctx context.Context, t Tenant) (created bool, issuedCertPEM []byte, err error)
	EnsureRole(ctx context.Context, tenantID string, r Role) (created bool, err error)
	EnsureAssignment(ctx context.Context, tenantID string, a Assignment) (created bool, err error)
	EnsureDatabase(ctx context.Context, tenantID string, d Database) (created bool, err error)
	Remove(ctx context.Context, item Item) error
}

// Result reports an Apply.
type Result struct {
	// Digest is the applied seed's digest.
	Digest string
	// Unchanged is true when the cluster had already applied this seed and
	// the call wrote nothing.
	Unchanged bool
	// IssuedCertPEM holds, per tenant id, the first Admin's certificate
	// issued for a CSR by this call.
	IssuedCertPEM map[string][]byte
}

const (
	stateApplying = "applying"
	stateApplied  = "applied"

	entryIntended = "intended"
	entryCreated  = "created"
	entryExisting = "existing"
)

type journalEntry struct {
	Item   Item   `json:"item"`
	Status string `json:"status"`
}

type ledgerRecord struct {
	Digest  string         `json:"digest"`
	State   string         `json:"state"`
	Holder  string         `json:"holder"`
	Journal []journalEntry `json:"journal,omitempty"`
}

// applyMu serialises Apply within one process, so two calls on one node never
// work one claim at once.
var applyMu sync.Mutex

// ApplyOption configures Apply.
type ApplyOption func(*applyConfig)

type applyConfig struct {
	takeOverFrom string
}

// TakeOverFrom lets Apply take over a claim that old left applying and will
// never return to, such as a replaced node. The takeover is a
// compare-and-swap of the claim's holder, and the new holder resumes old's
// journal: an item old journalled as intended or created is the seed's own.
// It takes over nothing else: a claim held by another holder still refuses
// with *SeedInProgressError.
func TakeOverFrom(old string) ApplyOption {
	return func(c *applyConfig) { c.takeOverFrom = old }
}

// Apply writes s exactly once, all or nothing, under the cluster-wide claim
// in ledger. holder names the claimant and must be unique to the node (on a
// cluster, its replica id): a claim left applying by a crashed run is resumed
// only by the same holder, or taken over with TakeOverFrom. Calls in one
// process run one at a time, and every ledger write after the claim is a
// compare-and-swap, so a claim that changed under the run stops it with
// *ClaimLostError.
//
// A restart with the same seed after it was applied writes nothing and
// returns Unchanged. A different seed is refused with *SeedMismatchError and
// no write. A failed step removes every item the run created and releases
// the claim (*ApplyError with RolledBack); if a removal fails the claim stays
// held, journalled, for the holder's retry to converge. An item that existed
// before the seed is never removed.
func Apply(ctx context.Context, s *Seed, ledger Ledger, target Target, holder string, opts ...ApplyOption) (*Result, error) {
	if s == nil || !s.verified {
		return nil, &UnverifiedSeedError{}
	}
	if ledger == nil || target == nil || holder == "" {
		return nil, fmt.Errorf("firstboot seed: Apply needs a ledger, a target and a holder")
	}
	var cfg applyConfig
	for _, o := range opts {
		o(&cfg)
	}
	applyMu.Lock()
	defer applyMu.Unlock()
	rec := &ledgerRecord{Digest: s.Digest, State: stateApplying, Holder: holder}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, &LedgerError{Op: "encode", Cause: err}
	}
	stored, err := ledger.PutIfAbsent(ctx, LedgerKey, raw)
	if err != nil {
		return nil, &LedgerError{Op: "claim", Cause: err}
	}
	cur := raw
	if !stored {
		existing, existingRaw, err := loadRecord(ctx, ledger)
		if err != nil {
			return nil, err
		}
		switch {
		case existing.Digest != s.Digest:
			return nil, &SeedMismatchError{Applied: existing.Digest, Presented: s.Digest}
		case existing.State == stateApplied:
			return &Result{Digest: s.Digest, Unchanged: true}, nil
		case existing.Holder != holder && (cfg.takeOverFrom == "" || existing.Holder != cfg.takeOverFrom):
			return nil, &SeedInProgressError{Digest: s.Digest, Holder: existing.Holder}
		case existing.Holder != holder:
			existing.Holder = holder
			next, err := json.Marshal(existing)
			if err != nil {
				return nil, &LedgerError{Op: "encode", Cause: err}
			}
			swapped, err := ledger.CompareAndSwap(ctx, LedgerKey, existingRaw, next)
			if err != nil {
				return nil, &LedgerError{Op: "take over", Cause: err}
			}
			if !swapped {
				return nil, &ClaimLostError{Digest: s.Digest, Holder: holder}
			}
			existingRaw = next
		}
		rec, cur = existing, existingRaw
	} else if init, ok := target.(Initialised); ok {
		tenants, err := init.InitialisedTenants(ctx)
		if err == nil && len(tenants) > 0 {
			err = &ClusterInitialisedError{Tenants: tenants}
		}
		if err != nil {
			if _, derr := ledger.CompareAndDelete(ctx, LedgerKey, raw); derr != nil {
				return nil, &LedgerError{Op: "release", Cause: errors.Join(err, derr)}
			}
			return nil, err
		}
	}
	a := &applier{ledger: ledger, target: target, rec: rec, cur: cur, prior: map[Item]string{}}
	for _, e := range rec.Journal {
		a.prior[e.Item] = e.Status
	}
	result := &Result{Digest: s.Digest, IssuedCertPEM: map[string][]byte{}}
	for _, t := range s.Document.Tenants {
		err := a.step(ctx, Item{Kind: KindTenant, Tenant: t.ID}, func() (bool, error) {
			created, cert, err := target.EnsureTenant(ctx, t)
			if len(cert) > 0 {
				result.IssuedCertPEM[t.ID] = cert
			}
			return created, err
		})
		if err != nil {
			return nil, err
		}
		for _, r := range t.Roles {
			if err := a.step(ctx, Item{Kind: KindRole, Tenant: t.ID, Name: r.Name}, func() (bool, error) {
				return target.EnsureRole(ctx, t.ID, r)
			}); err != nil {
				return nil, err
			}
		}
		for _, as := range t.Assignments {
			if err := a.step(ctx, Item{Kind: KindAssignment, Tenant: t.ID, Name: as.Username, Role: as.Role}, func() (bool, error) {
				return target.EnsureAssignment(ctx, t.ID, as)
			}); err != nil {
				return nil, err
			}
		}
		for _, d := range t.Databases {
			if err := a.step(ctx, Item{Kind: KindDatabase, Tenant: t.ID, Name: d.Name}, func() (bool, error) {
				return target.EnsureDatabase(ctx, t.ID, d)
			}); err != nil {
				return nil, err
			}
		}
	}
	journal := rec.Journal
	rec.State, rec.Journal = stateApplied, nil
	if err := a.persist(ctx); err != nil {
		rec.State, rec.Journal = stateApplying, journal
		if errors.Is(err, errClaimLost) {
			return nil, &ClaimLostError{Digest: s.Digest, Holder: holder}
		}
		return nil, a.fail(ctx, "commit", &LedgerError{Op: "commit", Cause: err})
	}
	return result, nil
}

func loadRecord(ctx context.Context, ledger Ledger) (*ledgerRecord, []byte, error) {
	raw, err := ledger.Get(ctx, LedgerKey)
	if err != nil {
		return nil, nil, &LedgerError{Op: "read", Cause: err}
	}
	var rec ledgerRecord
	if err := json.Unmarshal(raw, &rec); err != nil || rec.Digest == "" {
		return nil, nil, &LedgerError{Op: "read", Cause: fmt.Errorf("unreadable seed claim %q", raw)}
	}
	return &rec, raw, nil
}

// errClaimLost is persist's report of a claim that changed under the run.
var errClaimLost = errors.New("the seed claim changed under this run")

type applier struct {
	ledger Ledger
	target Target
	rec    *ledgerRecord
	// cur is the claim as this run last read or wrote it.
	cur []byte
	// prior is the journal a resumed claim carried in.
	prior map[Item]string
}

// persist writes rec over cur, and only over cur.
func (a *applier) persist(ctx context.Context) error {
	next, err := json.Marshal(a.rec)
	if err != nil {
		return err
	}
	swapped, err := a.ledger.CompareAndSwap(ctx, LedgerKey, a.cur, next)
	if err != nil {
		return err
	}
	if !swapped {
		return errClaimLost
	}
	a.cur = next
	return nil
}

// journalFail stops the run on a failed journal write: a lost claim stops it
// without touching anything, any other failure rolls back.
func (a *applier) journalFail(ctx context.Context, item Item, err error) error {
	if errors.Is(err, errClaimLost) {
		return &ClaimLostError{Digest: a.rec.Digest, Holder: a.rec.Holder}
	}
	return a.fail(ctx, item.String(), &LedgerError{Op: "journal", Cause: err})
}

// step journals item (write-ahead) as existing when the target reports it
// exists and as intended otherwise, runs ensure, and records whether this
// seed created the item.
func (a *applier) step(ctx context.Context, item Item, ensure func() (bool, error)) error {
	idx := -1
	for i, e := range a.rec.Journal {
		if e.Item == item {
			idx = i
			break
		}
	}
	if idx < 0 {
		status := entryIntended
		if p, ok := a.target.(Prober); ok {
			exists, err := p.Exists(ctx, item)
			if err != nil {
				return a.fail(ctx, item.String(), err)
			}
			if exists {
				status = entryExisting
			}
		}
		a.rec.Journal = append(a.rec.Journal, journalEntry{Item: item, Status: status})
		idx = len(a.rec.Journal) - 1
		if err := a.persist(ctx); err != nil {
			return a.journalFail(ctx, item, err)
		}
	}
	created, err := ensure()
	if err != nil {
		if itemExisted(err) {
			// Not this seed's: the rollback leaves it.
			a.rec.Journal[idx].Status = entryExisting
		}
		return a.fail(ctx, item.String(), err)
	}
	status := entryExisting
	if prior := a.prior[item]; created || prior == entryIntended || prior == entryCreated {
		// An item a crashed run of this seed journalled as intended was
		// absent when it was journalled: this seed's own.
		status = entryCreated
	}
	if a.rec.Journal[idx].Status != status {
		a.rec.Journal[idx].Status = status
		if err := a.persist(ctx); err != nil {
			return a.journalFail(ctx, item, err)
		}
	}
	return nil
}

// fail removes, newest first, every item this seed created or meant to, and
// releases the claim when all are gone. It removes nothing when the claim is
// no longer this run's.
func (a *applier) fail(ctx context.Context, step string, cause error) error {
	if swapped, err := a.ledger.CompareAndSwap(ctx, LedgerKey, a.cur, a.cur); err != nil || !swapped {
		if err == nil {
			err = &ClaimLostError{Digest: a.rec.Digest, Holder: a.rec.Holder}
		}
		return &ApplyError{Step: step, Cause: cause, RollbackErr: err}
	}
	for i := len(a.rec.Journal) - 1; i >= 0; i-- {
		e := a.rec.Journal[i]
		if e.Status == entryExisting {
			continue
		}
		if err := a.target.Remove(ctx, e.Item); err != nil {
			a.rec.Journal = a.rec.Journal[:i+1]
			_ = a.persist(ctx)
			return &ApplyError{Step: step, Cause: cause, RollbackErr: fmt.Errorf("remove %s: %w", e.Item, err)}
		}
	}
	deleted, err := a.ledger.CompareAndDelete(ctx, LedgerKey, a.cur)
	if err == nil && !deleted {
		err = &ClaimLostError{Digest: a.rec.Digest, Holder: a.rec.Holder}
	}
	if err != nil {
		a.rec.Journal = nil
		_ = a.persist(ctx)
		return &ApplyError{Step: step, Cause: cause, RollbackErr: &LedgerError{Op: "release", Cause: err}}
	}
	return &ApplyError{Step: step, Cause: cause, RolledBack: true}
}
