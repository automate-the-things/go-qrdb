package node

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed/seedsvc"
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
	// Each node of a cluster sets its own (its replica id); empty is
	// "node", which suits a standalone node.
	Holder string
}

// SeedNotReadyError refuses a seed on a node whose services are not up:
// before Start, while sealed, or with no tenant onboarding (no CA).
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
	case svc == nil:
		return nil, &SeedNotReadyError{Reason: "services are not started"}
	case svc.TenantOnboarding == nil || svc.Tenant == nil:
		return nil, &SeedNotReadyError{Reason: "no tenant onboarding (the node has no CA)"}
	case svc.Role == nil || svc.User == nil || svc.Database == nil || svc.KV == nil:
		return nil, &SeedNotReadyError{Reason: "identity or database services are not wired"}
	}
	target := &seedsvc.Target{
		Onboarding: svc.TenantOnboarding,
		Tenants:    svc.Tenant,
		Roles:      svc.Role,
		Users:      svc.User,
		Databases:  svc.Database,
	}
	holder := opts.Holder
	if holder == "" {
		holder = "node"
	}
	return seed.Apply(ctx, s, PendingAdminCertStore(svc.KV), target, holder)
}
