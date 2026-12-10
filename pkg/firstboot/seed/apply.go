package seed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// LedgerKey is the cluster-wide key the seed claim is held under.
const LedgerKey = "firstboot-seed"

// Ledger is the cluster-wide store the seed claim lives in: the node's
// replicated system KV on raft, its local one standalone. It has the shape of
// firstboot.PendingAdminCertStore, so the same adapter serves both.
type Ledger interface {
	// PutIfAbsent atomically stores value under key only if key is absent.
	PutIfAbsent(ctx context.Context, key string, value []byte) (stored bool, err error)
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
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

// Target performs the writes of a seed. Each Ensure call is idempotent: it
// reports created=false, with a nil error, when the item already exists as
// the seed describes it. Remove deletes an item and reports nil when it is
// already absent; removing a tenant removes its first Admin.
type Target interface {
	// EnsureTenant creates the tenant with its first Admin bound by the
	// presented certificate or by the certificate issued for the CSR,
	// which it returns (nil for a presented certificate or an existing
	// tenant).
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

// Apply writes s exactly once, all or nothing, under the cluster-wide claim
// in ledger. holder names the claimant (the node id): a claim left applying
// by a crashed run is resumed only by the same holder.
//
// A restart with the same seed after it was applied writes nothing and
// returns Unchanged. A different seed is refused with *SeedMismatchError and
// no write. A failed step removes every item the run created and releases
// the claim (*ApplyError with RolledBack); if a removal fails the claim stays
// held, journalled, for the holder's retry to converge.
func Apply(ctx context.Context, s *Seed, ledger Ledger, target Target, holder string) (*Result, error) {
	if s == nil || !s.verified {
		return nil, &UnverifiedSeedError{}
	}
	if ledger == nil || target == nil || holder == "" {
		return nil, fmt.Errorf("firstboot seed: Apply needs a ledger, a target and a holder")
	}
	rec := &ledgerRecord{Digest: s.Digest, State: stateApplying, Holder: holder}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, &LedgerError{Op: "encode", Cause: err}
	}
	stored, err := ledger.PutIfAbsent(ctx, LedgerKey, raw)
	if err != nil {
		return nil, &LedgerError{Op: "claim", Cause: err}
	}
	if !stored {
		existing, err := loadRecord(ctx, ledger)
		if err != nil {
			return nil, err
		}
		switch {
		case existing.Digest != s.Digest:
			return nil, &SeedMismatchError{Applied: existing.Digest, Presented: s.Digest}
		case existing.State == stateApplied:
			return &Result{Digest: s.Digest, Unchanged: true}, nil
		case existing.Holder != holder:
			return nil, &SeedInProgressError{Digest: s.Digest, Holder: existing.Holder}
		}
		rec = existing
	} else if init, ok := target.(Initialised); ok {
		tenants, err := init.InitialisedTenants(ctx)
		if err == nil && len(tenants) > 0 {
			err = &ClusterInitialisedError{Tenants: tenants}
		}
		if err != nil {
			if derr := ledger.Delete(ctx, LedgerKey); derr != nil {
				return nil, &LedgerError{Op: "release", Cause: errors.Join(err, derr)}
			}
			return nil, err
		}
	}
	a := &applier{ledger: ledger, target: target, rec: rec, prior: map[Item]string{}}
	for _, e := range rec.Journal {
		a.prior[e.Item] = e.Status
	}
	result := &Result{Digest: s.Digest, IssuedCertPEM: map[string][]byte{}}
	for _, t := range s.Document.Tenants {
		t := t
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
		return nil, a.fail(ctx, "commit", &LedgerError{Op: "commit", Cause: err})
	}
	return result, nil
}

func loadRecord(ctx context.Context, ledger Ledger) (*ledgerRecord, error) {
	raw, err := ledger.Get(ctx, LedgerKey)
	if err != nil {
		return nil, &LedgerError{Op: "read", Cause: err}
	}
	var rec ledgerRecord
	if err := json.Unmarshal(raw, &rec); err != nil || rec.Digest == "" {
		return nil, &LedgerError{Op: "read", Cause: fmt.Errorf("unreadable seed claim %q", raw)}
	}
	return &rec, nil
}

type applier struct {
	ledger Ledger
	target Target
	rec    *ledgerRecord
	// prior is the journal a resumed claim carried in.
	prior map[Item]string
}

func (a *applier) persist(ctx context.Context) error {
	raw, err := json.Marshal(a.rec)
	if err != nil {
		return err
	}
	return a.ledger.Put(ctx, LedgerKey, raw)
}

// step journals item as intended (write-ahead), runs ensure, and records
// whether this seed created the item.
func (a *applier) step(ctx context.Context, item Item, ensure func() (bool, error)) error {
	idx := -1
	for i, e := range a.rec.Journal {
		if e.Item == item {
			idx = i
			break
		}
	}
	if idx < 0 {
		a.rec.Journal = append(a.rec.Journal, journalEntry{Item: item, Status: entryIntended})
		idx = len(a.rec.Journal) - 1
		if err := a.persist(ctx); err != nil {
			return a.fail(ctx, item.String(), &LedgerError{Op: "journal", Cause: err})
		}
	}
	created, err := ensure()
	if err != nil {
		return a.fail(ctx, item.String(), err)
	}
	status := entryExisting
	if prior := a.prior[item]; created || prior == entryIntended || prior == entryCreated {
		// An item a crashed run of this seed journalled is this seed's own.
		status = entryCreated
	}
	if a.rec.Journal[idx].Status != status {
		a.rec.Journal[idx].Status = status
		if err := a.persist(ctx); err != nil {
			return a.fail(ctx, item.String(), &LedgerError{Op: "journal", Cause: err})
		}
	}
	return nil
}

// fail removes, newest first, every item this seed created or meant to, and
// releases the claim when all are gone.
func (a *applier) fail(ctx context.Context, step string, cause error) error {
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
	if err := a.ledger.Delete(ctx, LedgerKey); err != nil {
		a.rec.Journal = nil
		_ = a.persist(ctx)
		return &ApplyError{Step: step, Cause: cause, RollbackErr: &LedgerError{Op: "release", Cause: err}}
	}
	return &ApplyError{Step: step, Cause: cause, RolledBack: true}
}
