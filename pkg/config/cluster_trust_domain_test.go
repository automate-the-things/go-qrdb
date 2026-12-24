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

package config

import (
	"errors"
	"testing"
)

// auth.cluster_trust_domain is minted into certificate SANs and pinned by the
// authenticator, so it is validated at load with the same round trip both
// apply (go-qrdb#519 review) rather than surfacing as a refusal at issue time.

func TestLoad_ClusterTrustDomainValid(t *testing.T) {
	path := writeTemp(t, validYAML+`
auth:
  enabled: true
  cluster_trust_domain: "cluster.example.com"
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Auth.EffectiveClusterTrustDomain(); got != "cluster.example.com" {
		t.Fatalf("EffectiveClusterTrustDomain = %q, want cluster.example.com", got)
	}
}

func TestLoad_NoClusterTrustDomainTakesTheDefault(t *testing.T) {
	path := writeTemp(t, validYAML+`
auth:
  enabled: true
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.Auth.EffectiveClusterTrustDomain(); got != DefaultClusterTrustDomain {
		t.Fatalf("EffectiveClusterTrustDomain = %q, want %q", got, DefaultClusterTrustDomain)
	}
}

func TestLoad_ClusterTrustDomainThatDoesNotRoundTripRefused(t *testing.T) {
	for _, td := range []string{"cluster.example.com/tenant/other", "cluster.example.com?x=1", "user@cluster.example.com"} {
		t.Run(td, func(t *testing.T) {
			path := writeTemp(t, validYAML+`
auth:
  enabled: true
  cluster_trust_domain: "`+td+`"
`)
			_, err := Load(path)
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != "auth.cluster_trust_domain" {
				t.Fatalf("Load = %v, want a ValidationError on auth.cluster_trust_domain", err)
			}
		})
	}
}

// The cluster has one trust domain setting. auth.spiffe_trust_domain was
// folded into auth.cluster_trust_domain and deleted, so a file still carrying
// it fails the way any unknown key does.
func TestLoad_SPIFFETrustDomainKeyIsUnknown(t *testing.T) {
	path := writeTemp(t, validYAML+`
auth:
  enabled: true
  spiffe_trust_domain: "tenants.example.com"
`)
	_, err := Load(path)
	var ue *UnknownFieldError
	if !errors.As(err, &ue) || ue.Path != "auth.spiffe_trust_domain" {
		t.Fatalf("Load = %v, want an UnknownFieldError on auth.spiffe_trust_domain", err)
	}
}

func TestAuthConfig_EffectiveClusterTrustDomain(t *testing.T) {
	var zero AuthConfig
	if got := zero.EffectiveClusterTrustDomain(); got != DefaultClusterTrustDomain {
		t.Errorf("default trust domain = %q, want %q", got, DefaultClusterTrustDomain)
	}
	a := AuthConfig{ClusterTrustDomain: "db.example.com"}
	if got := a.EffectiveClusterTrustDomain(); got != "db.example.com" {
		t.Errorf("configured trust domain = %q, want db.example.com", got)
	}
}
