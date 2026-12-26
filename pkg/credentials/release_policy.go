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

package credentials

import (
	"context"
	"slices"
	"strings"
)

// ReleasePolicy is a credential's release policy. A policy that names
// evidence is a release-on-evidence policy: the value is for release only
// to a caller that presents that evidence (for example an attestation the
// composing service verifies). Such a credential is kept only in a store
// of custody class platform: a provider-plaintext store's provider reads
// the value in the clear and a provider-envelope store's provider can open
// its envelope, both without any evidence, so create, SetReleasePolicy and
// MoveCredential refuse it in either with *ReleaseOnEvidenceCustodyError.
type ReleasePolicy struct {
	// Evidence names the kinds of evidence release requires. Empty means
	// no release-on-evidence policy.
	Evidence []string `json:"evidence,omitempty"`
}

// OnEvidence reports whether p is a release-on-evidence policy.
func (p ReleasePolicy) OnEvidence() bool {
	return slices.ContainsFunc(p.Evidence, func(e string) bool { return strings.TrimSpace(e) != "" })
}

// CreateOptions are the optional parts of CreateCredential.
type CreateOptions struct {
	// Release is the release policy the credential is created with, nil
	// for none.
	Release *ReleasePolicy
}

// refuseReleaseOnEvidence returns *ReleaseOnEvidenceCustodyError when a
// release-on-evidence policy p would be kept by a backend of descriptor d
// whose custody class is not platform: every other class, and a class that
// is not one of the three, lets a provider read the value without the
// evidence.
func refuseReleaseOnEvidence(name string, p *ReleasePolicy, d BackendDescriptor) error {
	if p == nil || !p.OnEvidence() || d.Custody == CustodyPlatform {
		return nil
	}
	return &ReleaseOnEvidenceCustodyError{Name: name, Backend: d.Name, Custody: d.Custody}
}

// CreateCredential stores value under name, as StoreCredential does, with
// the release policy of opts written in the same batch. A
// release-on-evidence policy in a backend whose custody class is not
// platform (provider-plaintext or provider-envelope) is refused
// with *ReleaseOnEvidenceCustodyError, and nothing is written. The manual
// strategy keeps no release policy and refuses one.
func (s *CredentialService) CreateCredential(ctx context.Context, name string, value []byte, opts CreateOptions) error {
	if opts.Release == nil {
		return s.StoreCredential(ctx, name, value)
	}
	if err := validateName(name); err != nil {
		return err
	}
	if err := validateValue(value); err != nil {
		return err
	}
	if s.strategy != StrategyBarrier {
		return &InvalidBackendError{Name: s.backend.Descriptor().Name, Reason: "the " + s.strategy + " strategy keeps no release policy"}
	}
	if err := refuseReleaseOnEvidence(name, opts.Release, s.backend.Descriptor()); err != nil {
		return err
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer release()
	policy := cloneReleasePolicy(opts.Release)
	if err := s.storeBarrierWith(ctx, name, value, func(meta *credentialMeta) bool {
		meta.Release = policy
		return true
	}); err != nil {
		return err
	}
	s.emitAudit(ctx, "store", name, map[string]any{"release_evidence": policy.Evidence})
	return nil
}

// SetReleasePolicy sets the release policy of the existing credential
// name; a policy with no evidence clears it. A release-on-evidence policy
// in a backend whose custody class is not platform is refused with
// *ReleaseOnEvidenceCustodyError and the credential is left as it is.
func (s *CredentialService) SetReleasePolicy(ctx context.Context, name string, policy ReleasePolicy) error {
	if err := validateName(name); err != nil {
		return err
	}
	if s.strategy != StrategyBarrier {
		return &InvalidBackendError{Name: s.backend.Descriptor().Name, Reason: "the " + s.strategy + " strategy keeps no release policy"}
	}
	if err := refuseReleaseOnEvidence(name, &policy, s.backend.Descriptor()); err != nil {
		return err
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer release()
	var next *ReleasePolicy
	if policy.OnEvidence() {
		next = cloneReleasePolicy(&policy)
	}
	if err := s.updatePolicyMeta(ctx, name, func(meta *credentialMeta) { meta.Release = next }); err != nil {
		return err
	}
	var evidence []string
	if next != nil {
		evidence = next.Evidence
	}
	s.emitAudit(ctx, "release_policy", name, map[string]any{"release_evidence": evidence})
	return nil
}

// ReleasePolicyOf returns the release policy of the credential name; the
// zero policy when none is set.
func (s *CredentialService) ReleasePolicyOf(ctx context.Context, name string) (ReleasePolicy, error) {
	if err := validateName(name); err != nil {
		return ReleasePolicy{}, err
	}
	meta, err := s.readMetaFor(ctx, name)
	if err != nil || meta == nil || meta.Release == nil {
		return ReleasePolicy{}, err
	}
	return *cloneReleasePolicy(meta.Release), nil
}

func cloneReleasePolicy(p *ReleasePolicy) *ReleasePolicy {
	if p == nil {
		return nil
	}
	return &ReleasePolicy{Evidence: slices.Clone(p.Evidence)}
}
