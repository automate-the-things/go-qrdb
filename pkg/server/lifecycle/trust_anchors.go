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
	"crypto/x509"
	"encoding/pem"
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
)

// WireTrustAnchors installs every tenant's registered trust anchors on a
// composer's client-auth trust pool -- the TLS-layer widening and the
// issuer-tenant binding at once -- and subscribes the pool's cache
// invalidation to anchor changes, so an anchor added or withdrawn on this
// node is reflected on the very next handshake. It also hands the pool to
// TenantOnboarding, which rebuilds it before answering a create. A nil pool,
// or a node built without a certificate provider (no anchors), is a no-op.
func (n *Node) WireTrustAnchors(pool *clienttrust.Pool) {
	if pool == nil || n.TrustAnchors == nil {
		return
	}
	pool.SetTrustAnchors(n.TrustAnchors, clienttrust.TenantListerFunc(n.trustAnchorTenants))
	n.ClientTrustChanges.Subscribe(pool.Invalidate)
	n.clientTrust.Store(pool)
}

// RefreshClientTrust rebuilds the trust pool WireTrustAnchors wired, returning
// once its next handshake reads the rebuilt trust. Before a pool is wired it
// has nothing to rebuild and returns nil. First boot calls it once it has
// installed an adopted SO's trust anchors (firstboot.ClientTrustRefresher).
func (n *Node) RefreshClientTrust(ctx context.Context) error {
	pool := n.clientTrust.Load()
	if pool == nil {
		return nil
	}
	return pool.Refresh(ctx)
}

// admitClientTrustCA hands a login CA the certificate provider holds --
// committed before anything is signed under it (cert.WithHeldCAObserver) --
// to the pool WireTrustAnchors wired, so the handshake right after a tenant
// create admits the first admin's certificate even when the pool's rebuild
// cannot read the store in time (clienttrust.Pool.Admit). Before a pool is
// wired there is nothing to admit to.
func (n *Node) admitClientTrustCA(ca *x509.Certificate) {
	if pool := n.clientTrust.Load(); pool != nil && !pool.Admit(ca) {
		// Refused while the pool withholds widening; its rebuild admits
		// the CA once it reads it back (#2369, #2370).
		slog.Debug("clienttrust: held login CA not admitted; awaiting rebuild", "subject", ca.Subject.String())
	}
}

// admitClientTrustAnchors hands the anchors a trust-anchor Add has just
// committed on this node -- the stored certificates Add returns, read from
// the registry's committed record -- to the pool WireTrustAnchors wired, as
// widening only (clienttrust.Pool.AdmitAnchors). A tenant create registers
// its bring-your-own-CA admin's anchors before it answers, so that admin's
// first handshake here succeeds without waiting on a rebuild.
func (n *Node) admitClientTrustAnchors(added []trustanchor.Anchor) {
	pool := n.clientTrust.Load()
	if pool == nil {
		return
	}
	certs := make([]*x509.Certificate, 0, len(added))
	for _, a := range added {
		block, _ := pem.Decode(a.CertPEM)
		if block == nil || block.Type != "CERTIFICATE" {
			continue
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		certs = append(certs, c)
	}
	if len(certs) > 0 && !pool.AdmitAnchors(certs) {
		// Refused while the pool withholds widening, or no anchor is a CA;
		// the rebuild ClientTrustChanges triggers reads them back.
		slog.Debug("clienttrust: committed trust anchors not admitted; awaiting rebuild", "anchors", len(certs))
	}
}

// admitAddedAnchors wraps r so every successful Add hands the anchors it
// committed to admit before Add returns. Remove, List and the rest pass
// through: a withdrawn anchor leaves trust through the rebuild that
// ClientTrustChanges triggers, never through a snapshot edit.
func admitAddedAnchors(r trustanchor.Registry, admit func([]trustanchor.Anchor)) trustanchor.Registry {
	if r == nil || admit == nil {
		return r
	}
	return &admittingAnchors{Registry: r, admit: admit}
}

type admittingAnchors struct {
	trustanchor.Registry
	admit func([]trustanchor.Anchor)
}

func (a *admittingAnchors) Add(ctx context.Context, tenantID string, bundlePEM []byte) ([]trustanchor.Anchor, error) {
	out, err := a.Registry.Add(ctx, tenantID, bundlePEM)
	if err == nil {
		a.admit(out)
	}
	return out, err
}

// settleClientTrust is RefreshClientTrust when a change to the trusted CAs
// is still waiting on the pool's rebuild, and nothing otherwise
// (clienttrust.Pool.Settle). Certificate issuance and enrollment call it
// before answering.
func (n *Node) settleClientTrust(ctx context.Context) error {
	pool := n.clientTrust.Load()
	if pool == nil {
		return nil
	}
	return pool.Settle(ctx)
}

// trustAnchorTenants lists every tenant that may hold trust anchors: each
// live tenant, and the system tenant whether or not it is listed.
func (n *Node) trustAnchorTenants(ctx context.Context) ([]string, error) {
	ids := []string{tenantid.System}
	if n.Tenant == nil {
		return ids, nil
	}
	tenants, err := n.Tenant.ListTenants(ctx)
	if err != nil {
		return nil, err
	}
	for _, t := range tenants {
		if !tenantid.IsSystem(t.ID) {
			ids = append(ids, t.ID)
		}
	}
	return ids, nil
}
