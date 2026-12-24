// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ceremony

import (
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"

	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// ServerTLSValidityDays is the validity, in days, of a server TLS
// certificate auto-provisioned by ServerTLSConfig. It matches the leaf
// validity the ceremony uses for its own TLS/SO certificates.
const ServerTLSValidityDays = 365

// baseServerSANs are the Subject Alternative Names every auto-provisioned
// server certificate carries: the loopback names clustertls gives every
// node's certificate, so a founder's and a joiner's carry the same set. The
// machine hostname and any caller-supplied SANs are added on top of these by
// ServerTLSConfig.
var baseServerSANs = clustertls.LoopbackSANs()

// ServerTLSConfig auto-provisions a server TLS configuration from the node's
// CeremonyCA. It issues a fresh leaf certificate for key — signed by the same
// CA that signs the node's own TLS/SO certificates, so clients that already
// trust the cluster CA verify it without further configuration — and returns a
// *tls.Config built by the constructor of pkg/tlsconfig.
//
// key is the leaf's private key as a crypto.Signer. Only its public half
// reaches the CA, and the handshake signs through it, so a key held on a
// device (TPM, PKCS#11, cloud KMS) serves without its bytes ever being
// exported. A nil key is a *ServerTLSError wrapping *IssueCertKeyError.
//
// The leaf carries SANs for localhost, 127.0.0.1, ::1, the machine hostname,
// and any extraSANs (e.g. a configured advertise host). Duplicate SANs are
// collapsed. The certificate is issued with ServerAuth + ClientAuth extended
// key usage so a node may also present it as a client identity on mutual-TLS
// cluster links, mirroring the cluster node leaf profile.
//
// The returned config asks for no client certificate. Requiring and authenticating a client certificate is the
// job of the auth middleware layered on top of the transport, so the transport
// itself never widens its stated client-verification posture here.
//
// A nil ca is a caller error and returns ErrNilCA — callers must fail closed
// rather than start a plaintext listener. Certificate issuance failures are
// wrapped in a *ServerTLSError.
func ServerTLSConfig(ctx context.Context, ca CeremonyCA, key crypto.Signer, extraSANs ...string) (*tls.Config, error) {
	if ca == nil {
		return nil, ErrNilCA
	}
	if key == nil {
		return nil, &ServerTLSError{Err: &IssueCertKeyError{Field: "a crypto.Signer"}}
	}

	sans := serverSANs(extraSANs)
	commonName := "localhost"
	if hostname, err := os.Hostname(); err == nil && hostname != "" {
		commonName = hostname
	}

	issued, err := ca.IssueCertificate(ctx, &IssueCertRequest{
		PublicKey:   key.Public(),
		CommonName:  commonName,
		SANs:        sans,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		// ValidityDays is intentionally short-lived relative to the CA so that
		// a long-running node re-provisions its leaf on restart.
		ValidityDays: ServerTLSValidityDays,
	})
	if err != nil {
		return nil, &ServerTLSError{Err: err}
	}

	if err := checkIssuedKey(issued, key.Public()); err != nil {
		return nil, &ServerTLSError{Err: err}
	}
	cert := tls.Certificate{
		Certificate: [][]byte{issued.Certificate.Raw},
		PrivateKey:  key,
		Leaf:        issued.Certificate,
	}

	cfg, err := tlsconfig.Server(tlsconfig.ServerOptions{Certificates: []tls.Certificate{cert}})
	if err != nil {
		return nil, &ServerTLSError{Err: err}
	}
	return cfg, nil
}

// checkIssuedKey confirms the CA certified the key it was given: a composed
// CA that returned no parsed certificate, or one for some other key, would
// otherwise surface as a handshake failure far from the cause.
func checkIssuedKey(issued *IssuedCert, want crypto.PublicKey) error {
	if issued == nil || issued.Certificate == nil {
		return &CertEncodeError{Err: errors.New("CA returned no certificate")}
	}
	got, ok := issued.Certificate.PublicKey.(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !got.Equal(want) {
		return &CertEncodeError{Err: errors.New("CA certified a different public key")}
	}
	return nil
}

// serverSANs returns the deduplicated union of the base server SANs, the
// machine hostname, and the caller-supplied extra SANs, preserving first-seen
// order for stable certificate contents.
func serverSANs(extra []string) []string {
	seen := make(map[string]struct{}, len(baseServerSANs)+len(extra)+1)
	out := make([]string, 0, len(baseServerSANs)+len(extra)+1)
	add := func(san string) {
		if san == "" {
			return
		}
		if _, ok := seen[san]; ok {
			return
		}
		seen[san] = struct{}{}
		out = append(out, san)
	}

	for _, san := range baseServerSANs {
		add(san)
	}
	if hostname, err := os.Hostname(); err == nil {
		add(hostname)
	}
	for _, san := range extra {
		add(san)
	}
	return out
}
