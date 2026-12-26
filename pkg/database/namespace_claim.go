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

package database

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// NamespaceClaimKeyPrefix is the key prefix of the object-storage namespace
// claims a catalog holds in its system store. A claim is cluster-wide: it
// is held in the store every member shares, whichever tenant's catalog
// records the database, because one bucket can be named by databases of
// different tenants.
const NamespaceClaimKeyPrefix = "__sys:dbnamespace/"

// NamespaceClaimKey returns the key of the claim of an object-storage
// namespace. The namespace key (ObjectStorageNamespacer) is hashed: it is
// provider settings, not a key-safe name.
func NamespaceClaimKey(namespace string) string {
	sum := sha256.Sum256([]byte(namespace))
	return NamespaceClaimKeyPrefix + hex.EncodeToString(sum[:])
}

// NamespaceClaim names the database incarnation that holds an
// object-storage namespace. It is kept in the system store, so it names the
// database by its incarnation alone -- an opaque id, never reused -- and never
// by the name the tenant gave it: an isolated tenant's database names are in
// its home store only. The provider's owner marker is a check and a
// write, two provider calls with no conditional put between them, so two
// members creating databases on one bucket could both find it unowned; the
// claim, written with the catalog store's own compare-and-set, is what
// lets only one of them proceed.
type NamespaceClaim struct {
	Namespace   string `json:"namespace"`
	TenantID    string `json:"tenant_id"`
	Incarnation string `json:"incarnation"`
}

// sameHolder reports whether c and o are one incarnation's claim of one
// namespace. A claim that names no incarnation names no database, and is no
// one's.
func (c NamespaceClaim) sameHolder(o NamespaceClaim) bool {
	return c.Incarnation != "" && c.Incarnation == o.Incarnation &&
		c.Namespace == o.Namespace &&
		tenantid.Normalize(c.TenantID) == tenantid.Normalize(o.TenantID)
}

// NamespaceClaimedError is returned by a create whose object-storage
// namespace is claimed by another database incarnation, of this or another
// tenant, created on this or another member. The create is refused before
// its provider is opened; it succeeds once the holder's drop has released
// the namespace.
type NamespaceClaimedError struct {
	// Name is the database whose create was refused.
	Name string
	// HolderTenantID and HolderIncarnation name the database holding the
	// claim. The holder may be another tenant's, so its name is not known
	// here and not disclosed.
	HolderTenantID    string
	HolderIncarnation string
}

// Error describes the refused create and the holder, never the namespace's
// provider settings.
func (e *NamespaceClaimedError) Error() string {
	return "database: object-storage namespace of " + strconv.Quote(e.Name) +
		" is claimed by database " + strconv.Quote(e.HolderIncarnation) +
		" of tenant " + strconv.Quote(tenantid.Normalize(e.HolderTenantID))
}

// NamespaceClaimUnknownError is returned by an object-storage create whose
// namespace cannot be told (no ObjectStorageNamespacer is wired, or the
// settings name none): with no namespace there is nothing to claim, and an
// unclaimed open could share a bucket with another database.
type NamespaceClaimUnknownError struct {
	Name string
	Err  error
}

// Error describes the create that could not claim its namespace.
func (e *NamespaceClaimUnknownError) Error() string {
	return "database: object-storage namespace of " + strconv.Quote(e.Name) + " cannot be claimed: " + e.Err.Error()
}

// Unwrap returns the namespacer's error.
func (e *NamespaceClaimUnknownError) Unwrap() error { return e.Err }

// NamespaceClaimIncarnationError refuses a claim naming no incarnation: no
// drop could release it and no create could tell whose it is.
type NamespaceClaimIncarnationError struct{ TenantID string }

// Error describes the refused claim.
func (e *NamespaceClaimIncarnationError) Error() string {
	return "database: object-storage namespace claim of tenant " +
		strconv.Quote(tenantid.Normalize(e.TenantID)) + " names no database incarnation"
}

// ClaimNamespace records claim in the system store, cluster-wide. A claim
// of the same holder is already held and is not an error. A claim of
// another holder is replaced only when stale reports it stale, and only
// while the store still holds that claim (compare-and-set); otherwise the
// claim is refused with *NamespaceClaimedError.
func (c *KVCatalog) ClaimNamespace(ctx context.Context, claim NamespaceClaim, stale func(holder NamespaceClaim) (bool, error)) error {
	key := NamespaceClaimKey(claim.Namespace)
	data, err := json.Marshal(claim)
	if err != nil {
		return &CatalogWriteError{Key: key, Err: err}
	}
	if claim.Incarnation == "" {
		return &CatalogWriteError{Key: key, Err: &NamespaceClaimIncarnationError{TenantID: claim.TenantID}}
	}
	for {
		stored, err := c.system.PutIfAbsent(ctx, key, data)
		if err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
		if stored {
			return nil
		}
		current, holder, err := c.namespaceHolder(ctx, key)
		if err != nil {
			return err
		}
		if current == nil {
			continue // released since the PutIfAbsent: try again
		}
		if holder.sameHolder(claim) {
			return nil
		}
		isStale, err := stale(holder)
		if err != nil {
			return err
		}
		if !isStale {
			return &NamespaceClaimedError{HolderTenantID: holder.TenantID, HolderIncarnation: holder.Incarnation}
		}
		swapped, err := c.system.CompareAndSwap(ctx, key, current, data)
		if err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
		if swapped {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
	}
}

// ReleaseNamespace removes claim from the system store, only while the
// store holds that holder's claim: a claim another incarnation has taken
// over since is left. Releasing an absent claim is not an error.
func (c *KVCatalog) ReleaseNamespace(ctx context.Context, claim NamespaceClaim) error {
	key := NamespaceClaimKey(claim.Namespace)
	for {
		current, holder, err := c.namespaceHolder(ctx, key)
		if err != nil {
			return err
		}
		if current == nil || !holder.sameHolder(claim) {
			return nil
		}
		deleted, err := c.system.CompareAndDelete(ctx, key, current)
		if err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
		if deleted {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
	}
}

// namespaceHolder reads the claim under key: its stored bytes (nil when
// there is none) and the claim they decode to.
func (c *KVCatalog) namespaceHolder(ctx context.Context, key string) ([]byte, NamespaceClaim, error) {
	var holder NamespaceClaim
	current, err := c.system.Get(ctx, key)
	if err != nil {
		return nil, holder, &CatalogReadError{Key: key, Err: err}
	}
	if current == nil {
		return nil, holder, nil
	}
	if err := json.Unmarshal(current, &holder); err != nil {
		return nil, holder, &CatalogReadError{Key: key, Err: err}
	}
	return current, holder, nil
}

// claimNamespace claims cfg's object-storage namespace for incarnation in
// cat, after the create recorded the incarnation's catalog record and
// before the provider is opened. A claim whose holder no longer has a
// record of its incarnation (a create that crashed before its rollback
// released the claim, or a drop that crashed before releasing it) is taken
// over: the provider's owner marker still refuses the open while the
// holder's data is unreleased. It returns nil and no claim for a database
// that is not object storage, or one with no provider block, which the
// factory refuses before any provider is reached.
func (m *Manager) claimNamespace(ctx context.Context, cat Catalog, cfg DatabaseConfig, incarnation string) (*NamespaceClaim, error) {
	if cfg.Backend != BackendObjstore || cfg.Objstore == nil {
		return nil, nil
	}
	ns, err := objectStorageNamespace(m.factory, cfg)
	if err != nil {
		return nil, &NamespaceClaimUnknownError{Name: cfg.Name, Err: err}
	}
	claim := NamespaceClaim{Namespace: ns, TenantID: cfg.TenantID, Incarnation: incarnation}
	stale := func(holder NamespaceClaim) (bool, error) {
		metas, err := cat.ListTenant(ctx, holder.TenantID)
		if err != nil {
			return false, err
		}
		return !slices.ContainsFunc(metas, func(meta DatabaseMeta) bool {
			return meta.Incarnation == holder.Incarnation
		}), nil
	}
	if err := cat.ClaimNamespace(ctx, claim, stale); err != nil {
		var claimed *NamespaceClaimedError
		if errors.As(err, &claimed) {
			// The claim carries no database name; the refused create is
			// this one.
			claimed.Name = cfg.Name
		}
		return nil, err
	}
	return &claim, nil
}

// releaseNamespaceClaim gives back the claim cfg's incarnation holds on its
// object-storage namespace, once the namespace itself is released. A
// database that is not object storage holds none.
func (m *Manager) releaseNamespaceClaim(ctx context.Context, cat Catalog, cfg DatabaseConfig) error {
	if !ownsObjectStorage(cfg) {
		return nil
	}
	ns, err := objectStorageNamespace(m.factory, cfg)
	if err != nil {
		return err
	}
	return cat.ReleaseNamespace(ctx, NamespaceClaim{Namespace: ns, TenantID: cfg.TenantID, Incarnation: cfg.Incarnation})
}

// warnNamespaceClaimKept logs a namespace claim that could not be given
// back. The namespace stays refused to other databases until a create
// finds the claim's holder gone and takes it over (claimNamespace).
func (m *Manager) warnNamespaceClaimKept(cfg DatabaseConfig, err error) {
	m.logger.Warn("object-storage namespace claim not released",
		slog.String("tenant", cfg.TenantID), slog.String("name", cfg.Name), slog.Any("error", err))
}
