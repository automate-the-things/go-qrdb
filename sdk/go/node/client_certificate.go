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
	"crypto/x509"
	"errors"
)

// ErrClientCertificateCheckNotWired is returned by
// Node.VerifyClientCertificate while the node has no client-certificate check
// to run: authentication is disabled (cfg.Auth.IsEnabled() == false), boot or
// a data-plane recycle has not completed, the restart release check has not
// admitted the node yet, or Close has retracted it. It says nothing about the
// certificate.
var ErrClientCertificateCheckNotWired = errors.New("node: client certificate check is not wired")

// VerifyClientCertificate reports whether the certificate chain[0] is one the
// node admits from a client of tenantID, by running the check a certificate
// presented to a node listener passes: the node's own mTLS authenticator, over
// the node's own trust pool, tenant directory and revocation state. nil means
// it is.
//
// chain is what the client presented, leaf first; the certificates after the
// leaf are intermediates to build with, never a chain taken as verified. The
// errors are the authenticator's own:
//
//   - sdk.ErrNoPeerCertificate for an empty chain;
//   - sdk.ErrInvalidClientCertificate for a nil or malformed certificate, and
//     for one that does not verify to the node's client authorities for client
//     authentication: an unknown authority, an expired certificate, a wrong
//     key usage;
//   - *sdk.TrustStateUnavailableError when it did not verify while the node
//     could not read those authorities in full;
//   - sdk.ErrCertificateRevoked, or a *sdk.RevocationCheckError when the
//     revocation state could not be read;
//   - *sdk.ClientCertificateTenantError when the certificate names no usable
//     tenant, a tenant that does not exist, or a tenant other than tenantID (a
//     *sdk.ClientCertificateOtherTenantError inside);
//   - *sdk.ClientCertificateTenantLookupError when the tenant could not be
//     looked up;
//   - *sdk.ClientCertificateIssuerMismatchError when the authority that signed
//     it does not speak for the tenant it names;
//   - *sdk.DelegationRefusedError when it carries a tenant-issued delegation
//     this node does not accept. A delegation it accepts for tenantID passes,
//     as it does on a listener.
//
// An empty tenantID is sdk.ErrNoExpectedClientCertificateTenant. A node with no
// check to run returns ErrClientCertificateCheckNotWired, and a quarantined
// node its Refusal.
//
// It shares the listeners' cache of not-revoked answers: a certificate judged
// before its revocation may pass for up to auth.revocation_cache_ttl longer, on
// this call as on a listener. A delegation is looked up on every call.
//
// The call writes no stored state. It covers the certificate only: it proves neither
// possession of the private key, which a TLS handshake or the caller's own
// proof must establish, nor that an enabled account is bound to the
// certificate. With sdk.ChainReplaceMTLS the listeners authenticate nobody by
// certificate, and this call still answers with the built-in check.
func (n *Node) VerifyClientCertificate(ctx context.Context, tenantID string, chain []*x509.Certificate) error {
	if err := n.Refusal(); err != nil {
		return err
	}
	if n.releasePending.Load() || n.trustPool.Load() == nil {
		return ErrClientCertificateCheckNotWired
	}
	verifier := n.authMiddleware.Load().ClientCertificateVerifier()
	if verifier == nil {
		return ErrClientCertificateCheckNotWired
	}
	return verifier.VerifyClientCertificate(ctx, tenantID, chain)
}
