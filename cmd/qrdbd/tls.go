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

package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// TLSBundle holds the CA and leaf certificate material generated for a
// node. It provides both the raw PEM bytes (for passing to the QUIC
// transport layer as MTLSConfig) and the parsed tls.Config (for the
// admin HTTP server).
type TLSBundle struct {
	// CACertPEM is the PEM-encoded CA certificate.
	CACertPEM []byte

	// CAKeyPEM is the PEM-encoded CA private key. Only populated for
	// auto-generated certificates so that additional client certificates
	// (e.g., admin bootstrap cert) can be signed.
	CAKeyPEM []byte

	// CertPEM is the PEM-encoded leaf certificate signed by the CA.
	CertPEM []byte

	// KeyPEM is the PEM-encoded private key for the leaf certificate.
	KeyPEM []byte

	// TLSConfig is the parsed TLS configuration for the admin HTTP
	// server, using the leaf certificate and TLS 1.3.
	TLSConfig *tls.Config

	// CACertPool is the server-trust pool: it verifies the certificates that
	// peer servers present (used as RootCAs by leader-forwarding and cluster
	// key-transport clients). It is the primary CA plus any operator-supplied
	// additional peer CAs.
	CACertPool *x509.CertPool

	// ClientCACertPool is the client-auth trust pool: it verifies the
	// certificates that clients present (used as ClientCAs on the listener). It
	// is the primary CA plus any operator-supplied client CAs, kept separate
	// from CACertPool so a CA trusted only to verify server peers cannot also
	// mint accepted client identities (and vice versa). For self-signed cluster
	// material both pools hold the same single CA.
	ClientCACertPool *x509.CertPool

	// Reloader provides atomic TLS certificate hot-reload. When non-nil,
	// the TLSConfig.GetCertificate callback is wired to use this reloader.
	Reloader *CertReloader

	// ExplicitTLS is true only for resolveTLS's path 1 (--tls-ca-file,
	// --tls-cert-file and --tls-key-file all supplied): CACertPEM is then
	// an operator-supplied trust anchor qrdb was never handed the private
	// key for, not bootstrap material for the cluster CA (Key A). It is
	// false for every other path, including path 2 (cached certs in
	// data-dir), which is this same node's own earlier self-issued
	// material and must still be offered to the cluster CA provider. See
	// docs/certificate-authority/architecture.md, "server TLS identity and
	// the cluster/login CA are separate concerns".
	ExplicitTLS bool

	// trustPool is the single, shared implementation of the dynamic
	// client-auth trust pool (pkg/clienttrust), installed on TLSConfig by
	// wireClientTrustPool. qrdbd, the SDK node builders, and the
	// qrdb_embedded composer all wire the SAME package rather than keeping
	// independent copies of this logic.
	trustPool *clienttrust.Pool

	// clientAuth holds the ClientAuth mode and ClientCAs pool every
	// client-facing listener sharing TLSConfig applies, read fresh on
	// every handshake by the hook wireClientTrustPool installs. See
	// SetClientAuthMode for why this is an atomic holder rather than a
	// direct mutation of TLSConfig.ClientAuth/.ClientCAs.
	clientAuth atomic.Pointer[clientAuthOverride]
}

// clientAuthOverride is the ClientAuth mode and ClientCAs pool
// SetClientAuthMode installs.
type clientAuthOverride struct {
	mode      tls.ClientAuthType
	clientCAs *x509.CertPool
}

// SetClientAuthMode atomically installs the ClientAuth mode and ClientCAs
// pool every client-facing listener sharing this bundle's TLSConfig
// applies, effective from the very next handshake. Call any number of
// times; the most recent call wins.
//
// NEVER mutate TLSConfig.ClientAuth or .ClientCAs directly once
// wireClientTrustPool has run -- the pre-host sealed-window listener (and,
// after it, every regular listener sharing this bundle) can still have an
// in-flight handshake reading those fields at the exact moment a later
// boot phase decides the auth-derived default (go-qrdb#591's review, item
// 3): the sealed-window listener's own graceful Stop is bounded by a fixed
// timeout (pkg/api/rest.Server.Stop and its siblings), so it can return --
// and the boot sequence proceed to install a new mode -- before a slow,
// still-open connection's handshake has actually finished reading them.
// This call is race-free because it is the ONLY thing that ever changes
// the applied mode after wireClientTrustPool runs; the struct's own fields
// are written only before any listener starts and never again.
//
// Must be called after wireClientTrustPool, which installs the hook that
// reads this instead of TLSConfig's own fields.
func (b *TLSBundle) SetClientAuthMode(mode tls.ClientAuthType, clientCAs *x509.CertPool) {
	b.clientAuth.Store(&clientAuthOverride{mode: mode, clientCAs: clientCAs})
}

// SetKeyBProvider installs the CertProvider the dynamic client-auth trust
// pool (wireClientTrustPool) reads Key B's CA certificates from. Call it
// once, as soon as the CertProvider exists -- which is after
// lifecycle.BuildServices runs, meaning after the barrier is first unsealed.
// Safe to call concurrently with a live GetConfigForClient hook: Key B
// trust is withdrawn until the pool's background loop has rebuilt from
// the newly installed provider. Must be called after wireClientTrustPool.
func (b *TLSBundle) SetKeyBProvider(p cert.CertProvider) {
	b.trustPool.SetKeyBProvider(p)
}

// SetClusterCA installs the cluster CA (Key A) resolver the dynamic
// client-auth trust pool consults: on every rebuild, to add it to the
// widened pool, and per request, to grant the cluster-CA exemption on the issuer-tenant
// binding (TrustPool's IsClusterCA/VerifyIssuer -- see auth.IssuerVerifier).
// Call it once, as soon as the cluster CA exists. Must be called after
// wireClientTrustPool.
//
// Key B is trusted via SetKeyBProvider ALONE, regardless of whether this is
// ever called: the per-tenant binding (VerifyIssuer's IsTenantIssuer
// branch) needs no cluster CA to operate, only the exemption does. What
// this call changes is whether the cluster CA ITSELF is in the pool and
// whether it is exempted from the per-tenant check (go-qrdb#560 review,
// B2-2 -- see pkg/clienttrust.Pool's own doc comments for the full
// reasoning, including why an INSTALLED resolver that starts failing is
// treated differently from one never installed at all).
func (b *TLSBundle) SetClusterCA(ca clienttrust.ClusterCA) {
	b.trustPool.SetClusterCA(ca)
}

// TrustPool returns the dynamic client-auth trust pool installed by
// wireClientTrustPool, so a caller (bootstrapAuthEnforcement) can wire it as
// the auth.IssuerVerifier the mTLS authenticator and the on-behalf
// forwarding path both enforce against. This MUST be the SAME *Pool
// instance SetKeyBProvider/SetClusterCA populate and Wire installed on this
// bundle's TLSConfig: the pool and the binding are the same object, by
// design (go-qrdb#560 review, B2-2), so Key B is never trusted at the TLS
// layer without the binding also being enforced at the authentication
// layer. Returns nil until wireClientTrustPool has run.
func (b *TLSBundle) TrustPool() *clienttrust.Pool {
	return b.trustPool
}

// serverTLSOptions are the TLS options of every server this bundle serves,
// the sealed-window listener and the regular one alike: the configuration,
// the CA pool the REST forwarding client verifies peers against, and the
// client trust pool the configuration is wired to. Every listener binds that
// pool to every call, so a share claim binds only a certificate it verifies.
func (b *TLSBundle) serverTLSOptions() []server.ServerOption {
	opts := []server.ServerOption{
		server.WithTLS(b.TLSConfig),
		server.WithCACertPool(b.CACertPool),
	}
	if b.trustPool != nil {
		opts = append(opts, server.WithPeerChainVerifier(b.trustPool))
	}
	return opts
}

// wireClientTrustPool installs TLSConfig.GetConfigForClient (via
// pkg/clienttrust), the dynamic client-auth trust pool every client-facing
// listener sharing this bundle's TLSConfig pointer (REST, gRPC, Unix, QUIC,
// MCP) verifies a presented client certificate against: Key A
// (TLSConfig.ClientCAs, the static pool already assigned there) plus every
// tenant's Key B CA certificate, read fresh from whatever provider
// SetKeyBProvider most recently installed. See
// docs/certificate-authority/architecture.md, "Key B trust on the
// client-facing listeners".
//
// Call once, before any listener using this bundle starts (including the
// pre-host sealed-window listener), so the hook is live even before
// SetKeyBProvider has ever been called -- at that point it returns (nil,
// nil), which keeps crypto/tls on the original, static config (Key A only),
// exactly the pre-unseal and post-reseal behavior the architecture
// prescribes.
//
// The peer/Raft/enrollment transport never shares this bundle's TLSConfig:
// it builds its own trust pool directly from CACertPEM (Key A only -- see
// quicraftconfig.MTLSConfig in start.go), so a Key B leaf is refused there
// regardless of what this pool trusts.
func (b *TLSBundle) wireClientTrustPool() {
	// Seeded from TLSConfig's own current values -- the pre-unseal
	// baseline applyTLSClientAuth and the unconditional ClientCAs
	// assignment above this call's own call site already set -- so a
	// caller that never calls SetClientAuthMode sees exactly that.
	b.clientAuth.Store(&clientAuthOverride{mode: b.TLSConfig.ClientAuth, clientCAs: b.TLSConfig.ClientCAs})
	// Installed BEFORE b.trustPool.Wire below, so Pool's own composability
	// (Wire composes with whatever GetConfigForClient hook already exists
	// rather than overwriting it) captures this hook as the base its own
	// widening applies on top of -- this hook's returned clone, carrying
	// the CURRENT atomic ClientAuth/ClientCAs, never TLSConfig's own
	// fields directly (see SetClientAuthMode's own doc comment for why).
	b.TLSConfig.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		ov := b.clientAuth.Load()
		clone := b.TLSConfig.Clone()
		clone.ClientAuth = ov.mode
		clone.ClientCAs = ov.clientCAs
		clone.GetConfigForClient = nil
		return clone, nil
	}
	b.trustPool = clienttrust.New()
	b.trustPool.Wire(b.TLSConfig)
}

// listenerTLS builds the configuration the client-facing listeners share. The
// pool clients are verified against is part of it from the start; the
// client-certificate mode is chosen later (applyTLSClientAuth,
// SetClientAuthMode).
func listenerTLS(cert tls.Certificate, clientCAs *x509.CertPool) (*tls.Config, error) {
	return tlsconfig.Server(tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    clientCAs,
		NextProtos:   []string{"h3", "h2", "http/1.1"},
	})
}

// loadTLSFromDir attempts to load TLS certificate material from the
// standard file names in dataDir: ca.pem, node-cert.pem, node-key.pem.
// If all three files exist they are loaded via loadTLSFromFiles. If the
// optional ca-key.pem is present it populates CAKeyPEM. When the
// required files do not exist, nil is returned without an error
// (indicating no cached certificates are available).
func loadTLSFromDir(dataDir string) (*TLSBundle, error) {
	m, err := clustertls.LoadFromDir(dataDir)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, nil
	}
	// Re-use the admin-specific file loader to build the parsed tls.Config and
	// the deduplicated CA cert pool that qrdbd's admin HTTP server requires.
	caPath := filepath.Join(dataDir, "ca.pem")
	certPath := filepath.Join(dataDir, "node-cert.pem")
	keyPath := filepath.Join(dataDir, "node-key.pem")
	bundle, err := loadTLSFromFiles(caPath, certPath, keyPath)
	if err != nil {
		return nil, err
	}
	bundle.CAKeyPEM = m.CAKeyPEM
	return bundle, nil
}

// tlsBundleFromMaterial assembles a qrdbd TLSBundle from raw clustertls
// Material by parsing the key pair and building the CA cert pool for the
// admin HTTP server.
func tlsBundleFromMaterial(m *clustertls.Material) (*TLSBundle, error) {
	cert, err := tls.X509KeyPair(m.CertPEM, m.KeyPEM)
	if err != nil {
		return nil, &TLSGenerateError{Err: err}
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(m.CACertPEM) {
		return nil, &TLSGenerateError{Err: errors.New("no certificates in CA PEM material")}
	}

	listener, err := listenerTLS(cert, pool)
	if err != nil {
		return nil, &TLSGenerateError{Err: err}
	}

	return &TLSBundle{
		CACertPEM:        m.CACertPEM,
		CAKeyPEM:         m.CAKeyPEM,
		CertPEM:          m.CertPEM,
		KeyPEM:           m.KeyPEM,
		CACertPool:       pool,
		ClientCACertPool: pool, // self-signed cluster CA verifies both roles
		TLSConfig:        listener,
	}, nil
}

// loadTLSFromFiles loads TLS certificate material from the given file
// paths and returns a TLSBundle. The caFile provides the CA certificate
// for peer verification; certFile and keyFile provide the leaf cert and
// key for this node.
func loadTLSFromFiles(caFile, certFile, keyFile string) (*TLSBundle, error) {
	return loadTLSFromFilesWithExtra(caFile, certFile, keyFile, nil, nil)
}

// loadTLSFromFilesWithExtra loads TLS certificate material from the
// supplied file paths and returns a bundle with two distinct trust pools.
// additionalCAs is layered onto CACertPool, the server-trust pool used as
// RootCAs for peer verification (e.g. cfg.TLS.AdditionalCAs); clientCAFiles
// is layered onto ClientCACertPool, the client-auth pool used as ClientCAs
// (e.g. cfg.MTLS.ClientCAFiles). The two pools are kept separate so a CA
// trusted for one role is not silently trusted for the other; the primary
// caFile seeds both. All paths flow through loadCAFilesUnion which
// deduplicates by canonical filename.
func loadTLSFromFilesWithExtra(caFile, certFile, keyFile string, additionalCAs, clientCAFiles []string) (*TLSBundle, error) {
	caCertPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, &TLSLoadError{Path: caFile, Err: err}
	}

	certPEM, err := os.ReadFile(certFile)
	if err != nil {
		return nil, &TLSLoadError{Path: certFile, Err: err}
	}

	keyPEM, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, &TLSLoadError{Path: keyFile, Err: err}
	}

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, &TLSLoadError{Path: certFile, Err: err}
	}

	// Server-trust pool: the primary CA plus any additional peer-trust CAs
	// (cfg.TLS.AdditionalCAs). Used as RootCAs when this node verifies the
	// certificate a peer server presents.
	serverPool := x509.NewCertPool()
	if !serverPool.AppendCertsFromPEM(caCertPEM) {
		return nil, &TLSLoadError{Path: caFile, Err: errNoCertsInPEM}
	}
	if extra, err := loadCAFilesUnion(append([]string{caFile}, additionalCAs...)); err != nil {
		return nil, err
	} else if extra != nil {
		serverPool = extra
	}

	// Client-auth pool: the primary CA plus any dedicated client-auth CAs
	// (cfg.MTLS.ClientCAFiles). Used as ClientCAs when this node verifies the
	// certificate a client presents. Kept separate from serverPool so a CA
	// trusted only for one role cannot be used for the other.
	clientPool := x509.NewCertPool()
	if !clientPool.AppendCertsFromPEM(caCertPEM) {
		return nil, &TLSLoadError{Path: caFile, Err: errNoCertsInPEM}
	}
	if extra, err := loadCAFilesUnion(append([]string{caFile}, clientCAFiles...)); err != nil {
		return nil, err
	} else if extra != nil {
		clientPool = extra
	}

	listener, err := listenerTLS(cert, clientPool)
	if err != nil {
		return nil, &TLSLoadError{Path: certFile, Err: err}
	}

	return &TLSBundle{
		CACertPEM:        caCertPEM,
		CertPEM:          certPEM,
		KeyPEM:           keyPEM,
		CACertPool:       serverPool,
		ClientCACertPool: clientPool,
		TLSConfig:        listener,
	}, nil
}

// loadCAFilesUnion loads the union of CA PEM files from the supplied
// paths into a single x509.CertPool. Paths are deduplicated by their
// canonical (absolute, symlink-evaluated) filename so that the same CA
// referenced from multiple input slices is parsed only once. An empty
// or nil paths slice yields a nil pool with no error so callers can
// distinguish "no additional trust" from a hard failure. Each PEM file
// must contain at least one CERTIFICATE block; missing files and
// malformed PEM data return a *TLSLoadError.
func loadCAFilesUnion(paths []string) (*x509.CertPool, error) {
	if len(paths) == 0 {
		return nil, nil
	}

	pool := x509.NewCertPool()
	seen := make(map[string]struct{}, len(paths))
	added := false

	for _, raw := range paths {
		if raw == "" {
			continue
		}
		canonical, err := canonicalizePath(raw)
		if err != nil {
			return nil, &TLSLoadError{Path: raw, Err: err}
		}
		if _, dup := seen[canonical]; dup {
			continue
		}
		seen[canonical] = struct{}{}

		// #nosec G304 - CA paths come from validated configuration.
		data, err := os.ReadFile(canonical)
		if err != nil {
			return nil, &TLSLoadError{Path: canonical, Err: err}
		}
		if !pool.AppendCertsFromPEM(data) {
			return nil, &TLSLoadError{Path: canonical, Err: errNoCertsInPEM}
		}
		added = true
	}

	if !added {
		return nil, nil
	}
	return pool, nil
}

// canonicalizePath converts a CA file path into a stable identifier
// suitable for filename-based deduplication. It evaluates symlinks
// when possible and falls back to filepath.Abs when the path is not
// yet present on disk so that callers receive a deterministic key
// even before the read attempt fails.
func canonicalizePath(path string) (string, error) {
	if abs, err := filepath.Abs(path); err == nil {
		path = abs
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		// EvalSymlinks fails on missing files; surface the absolute
		// path so deduplication still works and the subsequent
		// os.ReadFile call reports the underlying I/O error.
		if errors.Is(err, os.ErrNotExist) {
			return path, nil
		}
		return "", err
	}
	return resolved, nil
}

// loadCACertPool loads a CA certificate pool from the given PEM file
// path. When path is empty, nil is returned (the caller should use the
// system certificate pool or skip verification). This is used by CLI
// commands like status and peers that only need to verify the server
// certificate, not present a client certificate.
func loadCACertPool(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, &TLSLoadError{Path: path, Err: err}
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, &TLSLoadError{Path: path, Err: errNoCertsInPEM}
	}

	return pool, nil
}

// checkClientCertFlags refuses a client certificate given without its key, or
// a key without its certificate, with a *clientCertFlagError. Both set, or
// neither, is accepted.
func checkClientCertFlags(certFile, keyFile string) error {
	switch {
	case certFile != "" && keyFile == "":
		return &clientCertFlagError{given: "--tls-cert-file", missing: "--tls-key-file"}
	case certFile == "" && keyFile != "":
		return &clientCertFlagError{given: "--tls-key-file", missing: "--tls-cert-file"}
	default:
		return nil
	}
}

// fileExists returns true when the path refers to an existing regular file.
func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// wireCertReloader creates a CertReloader for the given certificate and
// key paths, then wires it into the bundle's TLSConfig so that the
// GetCertificate callback atomically serves the latest certificate from
// disk, and GetClientCertificate presents that same certificate on every
// connection the node dials with this config (leader and replica
// forwarding copy both hooks). The static Certificates slice is cleared,
// so without the client hook a dialed connection would present no
// certificate at all and the peer's mTLS check would reject it. The
// reloader is stored on the bundle for lifecycle management.
func wireCertReloader(bundle *TLSBundle, certPath, keyPath string, logger *slog.Logger) error {
	reloader, err := NewCertReloader(certPath, keyPath, logger)
	if err != nil {
		return err
	}

	bundle.TLSConfig.GetCertificate = reloader.GetCertificate
	bundle.TLSConfig.GetClientCertificate = reloader.GetClientCertificate
	bundle.TLSConfig.Certificates = nil
	bundle.Reloader = reloader

	return nil
}
