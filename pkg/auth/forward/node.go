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

package forward

import (
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
)

// SignCaller signs the assertion that caller made the request b binds, as the
// node nodeID holding key. A holder caller's assertion carries its holder
// profile, and a delegated caller's its delegation certificate (Carry). With no
// authenticated caller, or no node signing identity, it returns
// *ForwardUnsignedError: a forward must never be authorized as the forwarding
// node instead of its caller.
func SignCaller(caller *auth.Identity, b Binding, key crypto.Signer, nodeID string, now time.Time) (assertionB64, sigB64 string, err error) {
	if caller == nil || caller.Subject == "" {
		return "", "", &ForwardUnsignedError{Reason: "no authenticated caller"}
	}
	if key == nil || nodeID == "" {
		return "", "", &ForwardUnsignedError{Reason: "this node has no signing identity"}
	}
	a := b.Assertion(caller.Subject, caller.TenantID, nodeID, now)
	a.Carry(caller)
	return Sign(a, key)
}

// Carry stamps a with what the receiving node needs to rebuild caller as the
// identity it is, beyond its name: a holder's profile, so it stays a holder,
// a delegated caller's delegation certificate, which the receiving node
// verifies again rather than taking this node's word for, and a service
// principal's record and credential, which it reads again.
func (a *CallerAssertion) Carry(caller *auth.Identity) {
	if caller == nil {
		return
	}
	a.HolderProfile = caller.Metadata[auth.HolderProfileMetadataKey]
	if d, ok := auth.DelegationOf(caller); ok {
		a.Delegation = base64.StdEncoding.EncodeToString(d.Certificate)
	}
	if login, ok := auth.ServiceLoginOf(caller); ok {
		a.ServicePrincipalID = login.PrincipalID
		a.ServiceCredentialID = login.CredentialID
	}
}

// NodeIdentity extracts the on-behalf signing key and this node's
// SPIFFE node id from the node's own TLS identity certificate. It returns
// (nil, "") when no usable identity is present, and a signer with an empty
// node id when the certificate carries no node SAN: such a node cannot sign an
// assertion a peer would honor. Both
// the static Certificates slice and a GetClientCertificate callback are probed
// so the derivation works regardless of how the transport TLS was provisioned.
func NodeIdentity(tlsCfg *tls.Config) (crypto.Signer, string) {
	if tlsCfg == nil {
		return nil, ""
	}

	leaf := leafCertificate(tlsCfg)
	if leaf == nil {
		return nil, ""
	}

	signer, ok := leaf.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, ""
	}

	parsed := leaf.Leaf
	if parsed == nil {
		if len(leaf.Certificate) == 0 {
			return nil, ""
		}
		var perr error
		parsed, perr = x509.ParseCertificate(leaf.Certificate[0])
		if perr != nil {
			return nil, ""
		}
	}

	// The node id is not trust-domain-pinned here: it merely stamps the
	// assertion's ForwarderNodeID, which the leader re-checks against the
	// mTLS peer certificate it actually verified against the cluster CA.
	nodeID, err := spiffe.NodeFromCert(parsed, "")
	if err != nil {
		return signer, ""
	}
	return signer, nodeID.NodeID
}

// leafCertificate returns the node's own TLS identity certificate from cfg,
// preferring the static Certificates slice and falling back to a
// GetClientCertificate callback. It returns nil when neither yields a
// certificate with a usable private key.
func leafCertificate(cfg *tls.Config) *tls.Certificate {
	if len(cfg.Certificates) > 0 && cfg.Certificates[0].PrivateKey != nil {
		return &cfg.Certificates[0]
	}
	if cfg.GetClientCertificate != nil {
		if cert, err := cfg.GetClientCertificate(&tls.CertificateRequestInfo{}); err == nil &&
			cert != nil && cert.PrivateKey != nil {
			return cert
		}
	}
	return nil
}
