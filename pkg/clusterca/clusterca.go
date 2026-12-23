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

// Package clusterca is the production home of the cluster CA (Key A): a
// cakey.Provider-backed signing authority for node-leaf issuance and
// member-side cluster-join CSR signing, replicated and barrier-encrypted
// through kvstore.KVStore instead of a local ca-key.pem file.
//
// It is the orchestration layer over pkg/cakey (the provider seam) and
// pkg/clustertls (the certificate-shape primitives): this package owns
// WHERE Key A lives and WHO can sign with it; pkg/clustertls owns WHAT a
// cluster certificate looks like.
package clusterca

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/keyalg"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// minRSAKeyBits is the smallest RSA modulus IssueLeafForKey accepts in a
// joiner-supplied CSR.
const minRSAKeyBits = 2048

// CheckPublicKeyStrength refuses a caller-supplied public key (from a
// joiner's CSR) that is not strong enough for a cluster-member leaf:
// ECDSA weaker than P-256 and RSA under minRSAKeyBits. Ed25519 and every ML-DSA parameter set are always
// accepted. Any other key type is
// refused outright -- this package does not attempt to classify a type
// crypto/x509 itself does not recognize as safe to sign.
//
// Exported so pkg/clusterenroll's HandleJoinRequest can run it BEFORE
// ConsumeJoinToken, not only inside IssueLeafForKey afterward: a weak key
// should not cost the joiner its single-use token. IssueLeafForKey still
// runs it too (cheaply redundant), so a caller that reaches it some other
// way is still covered.
func CheckPublicKeyStrength(pub crypto.PublicKey) error {
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		if k.Curve.Params().BitSize < elliptic.P256().Params().BitSize {
			return &WeakKeyError{KeyType: fmt.Sprintf("ECDSA/%s", k.Curve.Params().Name)}
		}
		return nil
	case ed25519.PublicKey, *mldsa.PublicKey:
		return nil
	case *rsa.PublicKey:
		if k.N.BitLen() < minRSAKeyBits {
			return &WeakKeyError{KeyType: fmt.Sprintf("RSA/%d", k.N.BitLen())}
		}
		return nil
	default:
		return &WeakKeyError{KeyType: fmt.Sprintf("%T", pub)}
	}
}

// Prefix is the kvstore.KVStore namespace the built-in SoftwareProvider
// persists the cluster CA's wrapped key and certificate under. It carries
// no tenant: Key A is one per cluster, not one per tenant (contrast
// pkg/cert's __sys:cert_ca/{tenantID}/).
const Prefix = "__sys:cluster_ca/"

// Subject is the Subject every auto-generated cluster CA certificate
// carries, matching clustertls.GenerateCA's today for continuity.
func Subject() pkix.Name {
	return pkix.Name{
		Organization: []string{"go-quicraft"},
		CommonName:   "qrdb-ca",
	}
}

// NewProvider returns the built-in software-backed Provider for Key A,
// persisted through kvStore. kvStore is the node's ordinary storage
// abstraction -- the local store in standalone mode, the replicated store
// in Raft mode -- so this provider behaves identically in either, and
// material adopted or generated in one mode reads back correctly in the
// other. It must support atomic multi-key batch writes
// (kvstore.MultiGuardedBatchKVStore): see cakey.NewSoftwareProvider on why.
//
// Construction performs no I/O (see cakey.NewSoftwareProvider): opts is
// typically cakey.WithAdoptMaterial when the caller holds in-memory
// bootstrap material (the crash window), and omitted otherwise.
func NewProvider(kvStore kvstore.MultiGuardedBatchKVStore, barrier seal.EncryptionBarrier, opts ...cakey.SoftwareProviderOption) *cakey.SoftwareProvider {
	return cakey.NewSoftwareProvider(kvStore, barrier, Prefix, Subject(), clustertls.CAValidity, opts...)
}

// IssueNodeLeaf is IssueNodeLeafWithAlgorithm with an ECDSA P-256 node key.
func IssueNodeLeaf(ctx context.Context, provider cakey.Provider, nodeURI ...string) (certPEM, keyPEM []byte, err error) {
	return IssueNodeLeafWithAlgorithm(ctx, provider, keyalg.ECDSAP256, nodeURI...)
}

// IssueNodeLeafWithAlgorithm generates a new node key pair of algorithm alg,
// which need not be the CA key's, and issues a leaf certificate for it signed through provider, using the same template
// clustertls.GenerateNodeCert applies (SANs from clustertls.LocalSANs,
// keyalg.LeafKeyUsage key usage, ServerAuth+ClientAuth
// extended key usage). nodeURI is an optional SPIFFE node URI SAN.
func IssueNodeLeafWithAlgorithm(ctx context.Context, provider cakey.Provider, alg keyalg.Algorithm, nodeURI ...string) (certPEM, keyPEM []byte, err error) {
	caCert, caKey, err := material(ctx, provider)
	if err != nil {
		return nil, nil, err
	}

	leafKey, err := keyalg.Generate(alg)
	if err != nil {
		return nil, nil, &clustertls.GenerateError{Err: err}
	}

	leafTemplate, err := clustertls.NodeLeafTemplate(clustertls.NodeValidity, nodeURI...)
	if err != nil {
		return nil, nil, err
	}
	leafTemplate.KeyUsage = keyalg.LeafKeyUsage(leafKey.Public())

	leafCertDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, leafKey.Public(), caKey)
	if err != nil {
		return nil, nil, &clustertls.GenerateError{Err: err}
	}

	keyPEM, err = keyalg.EncodePrivateKeyPEM(leafKey)
	if err != nil {
		return nil, nil, &clustertls.GenerateError{Err: err}
	}

	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafCertDER})
	return certPEM, keyPEM, nil
}

// IssueLeafForKey signs a node leaf certificate for a caller-supplied public
// key -- a joining node's own CSR-derived key during member-side cluster
// join -- using provider; the cluster CA's private key is never read out
// of provider, only used to sign. The leaf carries
// clustertls.IdentityLeafTemplate, NOT GenerateNodeCert's NodeLeafTemplate:
// CN "qrdb-node", NO DNS/IP SANs (this process's own hostnames and
// interface IPs belong on a leaf THIS node will serve from, never on one
// signed for a different node entirely -- B6, go-qrdb review), KeyUsage
// from keyalg.LeafKeyUsage, ExtKeyUsage ServerAuth+ClientAuth,
// clustertls.NodeValidity lifetime. nodeURI is the joining node's SPIFFE
// node ID, carried as the leaf's one URI SAN; peers verify the leaf by that
// identity. A non-empty URI that fails to parse returns a
// *clustertls.GenerateError.
func IssueLeafForKey(ctx context.Context, provider cakey.Provider, pub crypto.PublicKey, nodeURI ...string) (certPEM []byte, err error) {
	if err := CheckPublicKeyStrength(pub); err != nil {
		return nil, err
	}

	caCert, caKey, err := material(ctx, provider)
	if err != nil {
		return nil, err
	}

	leafTemplate, err := clustertls.IdentityLeafTemplate(clustertls.NodeValidity, nodeURI...)
	if err != nil {
		return nil, err
	}
	leafTemplate.KeyUsage = keyalg.LeafKeyUsage(pub)

	leafCertDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, pub, caKey)
	if err != nil {
		return nil, &clustertls.GenerateError{Err: err}
	}

	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafCertDER}), nil
}

// CACertPEM returns provider's CA certificate, PEM-encoded. It is public
// data and is served even when other operations on provider would refuse
// (e.g. a barrier-sealed SoftwareProvider still answers Certificate).
func CACertPEM(ctx context.Context, provider cakey.Provider) ([]byte, error) {
	if provider == nil {
		return nil, &NilProviderError{}
	}
	cert, err := provider.Certificate(ctx)
	if err != nil {
		return nil, &ProviderError{Op: "certificate", Err: err}
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), nil
}

// material resolves provider's certificate and signer together, wrapping
// either failure in a *ProviderError naming which call failed.
func material(ctx context.Context, provider cakey.Provider) (*x509.Certificate, crypto.Signer, error) {
	if provider == nil {
		return nil, nil, &NilProviderError{}
	}
	cert, err := provider.Certificate(ctx)
	if err != nil {
		return nil, nil, &ProviderError{Op: "certificate", Err: err}
	}
	signer, err := provider.Signer(ctx)
	if err != nil {
		return nil, nil, &ProviderError{Op: "signer", Err: err}
	}
	return cert, signer, nil
}
