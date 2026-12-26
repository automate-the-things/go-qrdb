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

package node

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed/seedsvc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// SeedOptions configures ApplyFirstBootSeed.
type SeedOptions struct {
	// Verifier verifies the seed's signature (go-xkms fills it,
	// seed-signing). Required: a seed presented with none is refused
	// with *seed.NoVerifierError.
	Verifier seed.Verifier
	// Policy lists the signature schemes this node accepts; a seed naming
	// another is refused with *seed.SchemeRefusedError.
	Policy seed.Policy
	// Holder names this node as the claimant of the cluster-wide seed
	// claim: a claim a crashed apply left is resumed only by its holder.
	// It must be unique to the node, so a clustered node must set it (its
	// replica id) and is refused without one; empty on a standalone node
	// is "node".
	Holder string
	// TakeOverFrom names a holder that left the claim applying and will
	// never return (a replaced node); this node takes its claim over and
	// resumes its journal (seed.TakeOverFrom). Empty takes over nothing.
	TakeOverFrom string
}

// errSeedHolderRequired refuses a clustered node's seed without a Holder.
var errSeedHolderRequired = errors.New("firstboot seed: a clustered node needs SeedOptions.Holder, unique to the node (its replica id)")

// seedLedger is the seed claim's ledger: the system identity namespace of the
// node's KV, as PendingAdminCertStore, with its compare-and-swap writes.
type seedLedger struct {
	systemPendingAdminCertStore
}

func (l seedLedger) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return l.kv.CompareAndSwap(ctx, l.namespacedKey(key), expected, next)
}

func (l seedLedger) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return l.kv.CompareAndDelete(ctx, l.namespacedKey(key), expected)
}

func newSeedLedger(kv service.KVServicer) seed.Ledger {
	return seedLedger{systemPendingAdminCertStore{kv: kv}}
}

// SeedNotReadyError refuses a seed on a node whose services are not up:
// before Start, while sealed, or with no tenant onboarding (no CA).
// A cluster initialised without a seed is refused with
// *seed.ClusterInitialisedError instead.
type SeedNotReadyError struct{ Reason string }

func (e *SeedNotReadyError) Error() string {
	return "firstboot seed: node not ready: " + e.Reason
}

// ApplyFirstBootSeed verifies raw, a DSSE first-boot seed, through
// opts.Verifier and applies it to the cluster exactly once, all or nothing
// (pkg/firstboot/seed). Nothing is written before the seed is verified. A
// restart presenting the same seed reports Unchanged and writes nothing; a
// different seed is refused with *seed.SeedMismatchError. The claim lives in
// the node's system KV, replicated through Raft on a clustered node.
func (n *Node) ApplyFirstBootSeed(ctx context.Context, raw []byte, opts SeedOptions) (*seed.Result, error) {
	s, err := seed.Open(ctx, raw, opts.Verifier, opts.Policy)
	if err != nil {
		return nil, err
	}
	svc := n.Services()
	switch {
	case n.IsSealed():
		return nil, &SeedNotReadyError{Reason: "the node is sealed"}
	case svc == nil:
		return nil, &SeedNotReadyError{Reason: "services are not started"}
	case svc.TenantOnboarding == nil || svc.Tenant == nil:
		return nil, &SeedNotReadyError{Reason: "no tenant onboarding (the node has no CA)"}
	case svc.Role == nil || svc.User == nil || svc.Database == nil || svc.KV == nil:
		return nil, &SeedNotReadyError{Reason: "identity or database services are not wired"}
	}
	tenants, ok := svc.Tenant.(seedsvc.Tenants)
	if !ok {
		return nil, &SeedNotReadyError{Reason: "the tenant service does not report who created a tenant"}
	}
	target := &seedsvc.Target{
		Onboarding: svc.TenantOnboarding,
		Tenants:    tenants,
		Roles:      svc.Role,
		Users:      svc.User,
		Databases:  svc.Database,
		Digest:     s.Digest,
	}
	holder := opts.Holder
	if holder == "" {
		if n.host != nil {
			return nil, errSeedHolderRequired
		}
		holder = "node"
	}
	var applyOpts []seed.ApplyOption
	if opts.TakeOverFrom != "" {
		applyOpts = append(applyOpts, seed.TakeOverFrom(opts.TakeOverFrom))
	}
	return seed.Apply(ctx, s, newSeedLedger(svc.KV), target, holder, applyOpts...)
}
