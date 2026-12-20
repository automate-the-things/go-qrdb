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

package node

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// fixedPolicy is a PolicySource holding one tenant's policy, and the
// TrustSource it verifies against.
type fixedPolicy struct {
	p     placementpolicy.Policy
	trust placementpolicy.Trust
}

func (f fixedPolicy) Current(_ context.Context, tenant string, _ placementpolicy.Trust) (placementpolicy.Policy, bool, error) {
	return f.p, tenant == f.p.Tenant, nil
}

func (f fixedPolicy) PolicyTrust(context.Context, string) (placementpolicy.Trust, error) {
	return f.trust, nil
}

// signedPolicy returns p as tenant acme's epoch-1 policy signed by a fresh
// first admin, with the trust that verifies it.
func signedPolicy(t *testing.T, p placementpolicy.Policy) fixedPolicy {
	t.Helper()
	admin, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tp, err := user.PublicKeySPKIThumbprint(admin.Public())
	require.NoError(t, err)
	p.Tenant, p.Epoch, p.IssuedAt = "acme", 1, time.Now().Unix()
	p, err = placementpolicy.Sign(admin, p)
	require.NoError(t, err)
	return fixedPolicy{p: p, trust: placementpolicy.Trust{
		Anchors:    barrierinit.Anchors{FirstAdmin: tp, At: time.Now()},
		Algorithms: placementpolicy.DefaultAlgorithms(),
	}}
}

// xkmsAttributes stands in for go-xkms's attested attribute source.
type xkmsAttributes struct{ asked []string }

func (x *xkmsAttributes) NodeAttributes(_ context.Context, identity string) (map[string]string, error) {
	x.asked = append(x.asked, identity)
	return map[string]string{"region": "eu"}, nil
}

// xkmsAdmission stands in for go-xkms's per-tenant appraisal.
type xkmsAdmission struct{ asked []string }

func (x *xkmsAdmission) AdmitNode(_ context.Context, tenantID, identity string) error {
	x.asked = append(x.asked, tenantID+"/"+identity)
	if identity != "spki:a" {
		return errors.New("no fresh attestation")
	}
	return nil
}

func TestNode_PlacementSeamsReachTheEvaluator(t *testing.T) {
	ctx := context.Background()
	attrs, admission := &xkmsAttributes{}, &xkmsAdmission{}
	o := &nodeOptions{}
	for _, opt := range []NodeOption{WithNodeAttributeSource(attrs), WithNodeAdmission(admission)} {
		opt(o)
	}

	resolved := server.ResolveCryptoOptions(mergeSeamOptions(*o, nil)...)
	require.Same(t, attrs, resolved.NodeAttributeSource)
	require.Same(t, admission, resolved.NodeAdmission)

	src := signedPolicy(t, placementpolicy.Policy{Selector: map[string]string{"region": "eu"}, RequireAttestation: true})
	e := resolved.PlacementEvaluator(src, src)
	require.Same(t, attrs, e.AttributeSource())
	require.Same(t, admission, e.Admission())

	require.NoError(t, e.Admit(ctx, "acme", placementpolicy.Member{Identity: "spki:a"}))
	err := e.Admit(ctx, "acme", placementpolicy.Member{Identity: "spki:b"})
	var refused *placementpolicy.NodeRefusedError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, placementpolicy.ReasonAdmissionRefused, refused.Reason)
	require.Equal(t, []string{"spki:a", "spki:b"}, attrs.asked, "the attribute source was not asked")
	require.Equal(t, []string{"acme/spki:a", "acme/spki:b"}, admission.asked, "the admission seam was not asked")

	// With neither option set, the evaluator has no seam: the policy refuses.
	plain := signedPolicy(t, placementpolicy.Policy{Selector: map[string]string{"region": "eu"}})
	bare := server.ResolveCryptoOptions(mergeSeamOptions(nodeOptions{}, nil)...).PlacementEvaluator(plain, plain)
	require.Nil(t, bare.AttributeSource())
	require.Nil(t, bare.Admission())
	require.ErrorIs(t, bare.Admit(ctx, "acme", placementpolicy.Member{Identity: "spki:a"}), placementpolicy.ErrNodeRefused)
}
