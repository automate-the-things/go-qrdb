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
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
)

// TestNode_AdmitClientTrustCA_TrustsTheCommittedCAWithNoRebuild pins the
// seam a tenant create's first admin passes through on a slow node: the CA
// the certificate provider holds before it signs the admin's certificate
// (cert.WithHeldCAObserver) is trusted by the wired pool's next handshake
// with no rebuild -- the provider's Key B read still knows nothing of it --
// while a CA nobody committed stays refused.
func TestNode_AdmitClientTrustCA_TrustsTheCommittedCAWithNoRebuild(t *testing.T) {
	ctx := context.Background()
	n := &Node{
		TrustAnchors:       trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore()),
		ClientTrustChanges: &trustanchor.Changes{},
		Tenant:             listTenantsStub{infos: []tenant.TenantInfo{{ID: "tenant-a"}}},
	}
	pool := clienttrust.New()
	pool.Wire(&tls.Config{ClientCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS13})
	pool.SetKeyBProvider(emptyKeyBProvider{})
	n.WireTrustAnchors(pool)
	if err := n.RefreshClientTrust(ctx); err != nil {
		t.Fatalf("RefreshClientTrust: %v", err)
	}

	_, committed := genSelfSignedCA(t)
	_, unknown := genSelfSignedCA(t)
	if _, err := pool.VerifyPeerChain(ctx, committed, nil); err == nil {
		t.Fatal("CA trusted before it was admitted; the test cannot tell an admit from none")
	}
	n.admitClientTrustCA(committed)
	if _, err := pool.VerifyPeerChain(ctx, committed, nil); err != nil {
		t.Fatalf("CA handed over by the provider not trusted with no rebuild: %v", err)
	}
	if _, err := pool.VerifyPeerChain(ctx, unknown, nil); err == nil {
		t.Fatal("a CA nobody committed was trusted")
	}
}

// TestNode_TrustAnchorAdd_TrustsTheCommittedAnchorWithNoRebuild pins the
// bring-your-own-CA half of a tenant create: the anchor an Add commits on
// the node's registry (the create registers its admin's anchors before it
// answers) is trusted by the wired pool's next handshake before any rebuild
// has run, while an anchor nobody added stays refused and a refused Add
// admits nothing.
func TestNode_TrustAnchorAdd_TrustsTheCommittedAnchorWithNoRebuild(t *testing.T) {
	ctx := context.Background()
	n := &Node{
		ClientTrustChanges: &trustanchor.Changes{},
		Tenant:             listTenantsStub{infos: []tenant.TenantInfo{{ID: "tenant-a"}}},
	}
	n.TrustAnchors = admitAddedAnchors(
		trustanchor.Observe(trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore()), n.ClientTrustChanges.Notify),
		n.admitClientTrustAnchors)
	pool := clienttrust.New()
	pool.Wire(&tls.Config{ClientCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS13})
	pool.SetKeyBProvider(emptyKeyBProvider{})
	n.WireTrustAnchors(pool)
	if err := n.RefreshClientTrust(ctx); err != nil {
		t.Fatalf("RefreshClientTrust: %v", err)
	}

	anchorPEM, anchor := genSelfSignedCA(t)
	_, unknown := genSelfSignedCA(t)
	if _, err := n.TrustAnchors.Add(ctx, "tenant-a", []byte("not a certificate")); err == nil {
		t.Fatal("Add accepted a bundle with no certificate")
	}
	if _, err := pool.VerifyPeerChain(ctx, anchor, nil); err == nil {
		t.Fatal("anchor trusted before it was added; the test cannot tell an admit from none")
	}
	// No Run loop serves the Add's invalidation here, and VerifyPeerChain
	// never reads storage: the published snapshot alone must hold the anchor.
	if _, err := n.TrustAnchors.Add(ctx, "tenant-a", anchorPEM); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if _, err := pool.VerifyPeerChain(ctx, anchor, nil); err != nil {
		t.Fatalf("anchor committed by Add not trusted with no rebuild: %v", err)
	}
	if _, err := pool.VerifyPeerChain(ctx, unknown, nil); err == nil {
		t.Fatal("an anchor nobody added was trusted")
	}
}

// TestNode_AdmitClientTrustCA_NothingWiredIsANoOp: a node with no wired
// pool has no trust to admit to.
func TestNode_AdmitClientTrustCA_NothingWiredIsANoOp(t *testing.T) {
	_, ca := genSelfSignedCA(t)
	(&Node{}).admitClientTrustCA(ca)
}
