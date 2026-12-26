// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// oneNodeCluster is a host whose system shard has one member, committed with
// its identity.
type oneNodeCluster struct{ identity string }

var _ service.MemberIdentityHost = oneNodeCluster{}

func (h oneNodeCluster) NodeIdentity() string { return h.identity }

func (h oneNodeCluster) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	return &quicraft.Membership{
		Nodes:      map[uint64]string{1: "node-1:7000"},
		Identities: map[uint64]string{1: h.identity},
	}, nil
}

// policyCA is a CA valid around platformNow.
type policyCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newPolicyCA(t *testing.T, name string) *policyCA {
	t.Helper()
	key := newPolicySigner(t)
	return &policyCA{key: key, cert: certifyPolicyKey(t, &x509.Certificate{
		Subject: pkix.Name{CommonName: name}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}, nil, key.Public(), key)}
}

func newPolicySigner(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return key
}

// certifyPolicyKey issues tmpl for pub, self-signed when parent is nil.
func certifyPolicyKey(t *testing.T, tmpl, parent *x509.Certificate, pub crypto.PublicKey, signer crypto.Signer) *x509.Certificate {
	t.Helper()
	tmpl.SerialNumber = big.NewInt(1)
	tmpl.NotBefore, tmpl.NotAfter = platformNow.Add(-time.Hour), platformNow.Add(time.Hour)
	if parent == nil {
		parent = tmpl
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	return c
}

// pem is ca's certificate, PEM encoded.
func (ca *policyCA) pem() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})
}

// client returns a new key and its client certificate under ca.
func (ca *policyCA) client(t *testing.T) (*ecdsa.PrivateKey, []byte) {
	t.Helper()
	key := newPolicySigner(t)
	c := certifyPolicyKey(t, &x509.Certificate{
		Subject: pkix.Name{CommonName: "admin"}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}, ca.cert, key.Public(), ca.key)
	return key, c.Raw
}

// tenantCAs is a certificate provider that publishes each tenant's CA, or
// fails to list them.
type tenantCAs struct {
	cert.CertProvider
	byTenant map[string]*policyCA
	err      error
}

func (p tenantCAs) CACertPEMs(context.Context) ([][]byte, error) {
	if p.err != nil {
		return nil, p.err
	}
	out := [][]byte{[]byte("not a certificate")}
	for _, ca := range p.byTenant {
		out = append(out, ca.pem())
	}
	return out, nil
}

func (p tenantCAs) IsTenantIssuer(_ context.Context, tenantID string, issuer *x509.Certificate) (bool, error) {
	ca, ok := p.byTenant[tenantID]
	return ok && bytes.Equal(ca.cert.Raw, issuer.Raw), nil
}

var servingSetPlacementActive = gatedHost{enabled: map[feature.Feature]bool{featuregate.ServingSetPlacement: true}}

// A tenant that keeps its own custody replaces its first policy under a
// certificate of its own CA -- the one the cluster issues under, or one it
// registered as a trust anchor -- and of no other tenant's; an epoch it has
// passed is then refused.
func TestPlacementPolicies_ATenantsOwnCASignsLaterEpochs(t *testing.T) {
	const tenantID = "acme"
	own, registered, foreign := newPolicyCA(t, "acme"), newPolicyCA(t, "acme-byo"), newPolicyCA(t, "globex")
	identity := "spki:" + strings.Repeat("ab", 32)

	for name, tt := range map[string]struct {
		node   *Node
		signer *policyCA
	}{
		"cluster-issued CA": {signer: own, node: &Node{CertProv: tenantCAs{byTenant: map[string]*policyCA{tenantID: own, "globex": foreign}}}},
		"registered anchor": {signer: registered, node: &Node{TrustAnchors: bundles{tenantID: registered, "globex": foreign}}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			bi, _, _ := newSignedBarrierInit(t, "unrelated")
			admin := newPolicySigner(t)
			thumbprint, err := user.PublicKeySPKIThumbprint(admin.Public())
			if err != nil {
				t.Fatal(err)
			}
			if err := bi.Anchors.PinFirstAdmin(ctx, clusterseal.TenantBarrier(tenantID), thumbprint); err != nil {
				t.Fatalf("PinFirstAdmin: %v", err)
			}
			policies := bi.placementPolicies(oneNodeCluster{identity}, servingSetPlacementRequired(servingSetPlacementActive), tt.node.tenantCA)
			set := func(epoch uint64, key *ecdsa.PrivateKey, certificate []byte) error {
				t.Helper()
				p, err := placementpolicy.Sign(key, placementpolicy.Policy{
					Tenant: tenantID, Epoch: epoch, IssuedAt: platformNow.Unix(), Nodes: []string{identity}, SignerCertificate: certificate,
				})
				if err != nil {
					t.Fatalf("Sign: %v", err)
				}
				_, err = policies.Set(ctx, p)
				return err
			}

			if err := set(1, admin, nil); err != nil {
				t.Fatalf("Set epoch 1: %v", err)
			}
			foreignKey, foreignCert := foreign.client(t)
			var refused *placementpolicy.PolicyError
			if err := set(2, foreignKey, foreignCert); !errors.As(err, &refused) || refused.Reason != barrierinit.ReasonUntrustedCertificate {
				t.Fatalf("Set epoch 2 under another tenant's CA = %v; want %s", err, barrierinit.ReasonUntrustedCertificate)
			}
			key, certificate := tt.signer.client(t)
			if err := set(2, key, certificate); err != nil {
				t.Fatalf("Set epoch 2 under the tenant's own CA: %v", err)
			}
			if got, found, err := policies.Get(ctx, tenantID); err != nil || !found || got.Epoch != 2 {
				t.Fatalf("Get = epoch %d, %v, %v; want epoch 2", got.Epoch, found, err)
			}
			var conflict *placementpolicy.EpochConflictError
			if err := set(1, admin, nil); !errors.As(err, &conflict) || conflict.Current != 2 {
				t.Fatalf("Set of the epoch passed = %v; want an EpochConflictError at epoch 2", err)
			}
		})
	}
}

// bundles is a trust anchor registry of each tenant's CA, managed elsewhere
// as an embedder's is.
type bundles map[string]*policyCA

func (b bundles) CABundle(_ context.Context, tenantID string) ([]byte, error) {
	if ca, ok := b[tenantID]; ok {
		return ca.pem(), nil
	}
	return nil, nil
}

func (bundles) Add(context.Context, string, []byte) ([]trustanchor.Anchor, error) {
	return nil, errors.ErrUnsupported
}

func (bundles) List(context.Context, string) ([]trustanchor.Anchor, error) { return nil, nil }

func (bundles) Remove(context.Context, string, string) error { return errors.ErrUnsupported }

// A tenant with no CA has no pool, and one whose CA cannot be read is an
// error, never a tenant without one.
func TestTenantCA_NoneOrUnreadable(t *testing.T) {
	ctx := context.Background()
	other := map[string]*policyCA{"globex": newPolicyCA(t, "globex")}
	n := &Node{CertProv: tenantCAs{byTenant: other}, TrustAnchors: trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())}
	if pool, err := n.tenantCA(ctx, "acme"); err != nil || pool != nil {
		t.Fatalf("tenantCA of a tenant with none = %v, %v; want nil", pool, err)
	}
	unreadable := errors.New("sealed")
	n.CertProv = tenantCAs{err: unreadable}
	if _, err := n.tenantCA(ctx, "acme"); !errors.Is(err, unreadable) {
		t.Fatalf("tenantCA = %v; want %v", err, unreadable)
	}
}
