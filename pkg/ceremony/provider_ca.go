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

package ceremony

import (
	"context"
	"crypto"
	"crypto/x509"
	"encoding/pem"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
)

// ProviderCA is a CeremonyCA backed by a cakey.Provider rather than a raw
// PEM key pair held for the lifetime of the value. Unlike LocalCA, it
// resolves the signer and certificate fresh on every call, so a re-seal,
// re-unseal, or an HSM/TPM/KMS failover behind the provider is reflected
// immediately rather than requiring a new CeremonyCA to be constructed.
//
// This is the CeremonyCA every signing path converges on once Key A is
// reachable through the provider seam (see
// docs/certificate-authority/architecture.md, "The CA key provider seam").
// LocalCA remains for the one case a Provider cannot cover: the pre-store
// bootstrap window, where cakey.StaticProvider wraps the in-memory key and
// is itself a Provider -- so in practice ProviderCA is used there too, and
// LocalCA is kept only for callers still holding raw PEM.
type ProviderCA struct {
	provider cakey.Provider
}

// Compile-time interface check.
var _ CeremonyCA = (*ProviderCA)(nil)

// NewProviderCA returns a CeremonyCA that signs through p. Returns
// *NilCeremonyCAProviderError when p is nil.
func NewProviderCA(p cakey.Provider) (*ProviderCA, error) {
	if p == nil {
		return nil, &NilCeremonyCAProviderError{}
	}
	return &ProviderCA{provider: p}, nil
}

// SignCSR resolves the provider's signer and certificate and signs csrPEM
// under the same subject-replacement rule every CeremonyCA in this package
// applies.
func (c *ProviderCA) SignCSR(ctx context.Context, csrPEM []byte, opts *SignCSROptions) (*x509.Certificate, error) {
	caCert, caKey, err := c.material(ctx)
	if err != nil {
		return nil, err
	}
	return signCSRWith(caCert, caKey, csrPEM, opts)
}

// CACertificate returns the provider's CA certificate, resolved through
// cakey.CertOnlyProvider's CertificateOnly when the wrapped provider offers
// it, so this call can never generate a CA as a side effect -- the trust
// path a TLS handshake resolves through (pkg/clienttrust.Pool) calls this,
// and a handshake must never mint a cluster CA merely because one has not
// been established yet (go-qrdb#591's review, B5). Falls back to
// Certificate for a provider with no cert-only accessor (StaticProvider, an
// Adapter over an externally-managed xkms CA), neither of which generates
// anything from Certificate either; see CertOnlyProvider's own doc comment.
func (c *ProviderCA) CACertificate(ctx context.Context) (*x509.Certificate, error) {
	if only, ok := c.provider.(cakey.CertOnlyProvider); ok {
		return only.CertificateOnly(ctx)
	}
	return c.provider.Certificate(ctx)
}

// CABundle returns the provider's CA certificate, PEM-encoded.
func (c *ProviderCA) CABundle() ([]byte, error) {
	cert, err := c.provider.Certificate(context.Background())
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), nil
}

// IssueCertificate issues a leaf certificate for req.PublicKey, signed
// through the provider.
func (c *ProviderCA) IssueCertificate(ctx context.Context, req *IssueCertRequest) (*IssuedCert, error) {
	caCert, caKey, err := c.material(ctx)
	if err != nil {
		return nil, err
	}
	return issueCertificateWith(caCert, caKey, req)
}

// material resolves the provider's certificate and signer together,
// reporting a *ProviderCASignerError or *ProviderCACertificateError naming
// which call failed.
func (c *ProviderCA) material(ctx context.Context) (*x509.Certificate, crypto.Signer, error) {
	cert, err := c.provider.Certificate(ctx)
	if err != nil {
		return nil, nil, &ProviderCACertificateError{Err: err}
	}
	signer, err := c.provider.Signer(ctx)
	if err != nil {
		return nil, nil, &ProviderCASignerError{Err: err}
	}
	return cert, signer, nil
}
