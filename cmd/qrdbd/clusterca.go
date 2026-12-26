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
	"context"
	"crypto/x509"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

const (
	// clusterCAPersistRetryDeadline bounds how long confirmClusterCAPersisted
	// retries a transient not-leader or read-index-not-ready read before
	// giving up. Right after waitForLeaderElection returns, the system
	// shard's leader has been observed, but this node's own read of it can
	// still race a brief settling window -- even on a single-node shard --
	// so the first answer this node sees can be "not leader, leader
	// unknown", or a new leader's ReadIndex warm-up. Bounded
	// so a genuinely stuck shard still fails the boot instead of hanging
	// it forever.
	clusterCAPersistRetryDeadline = 30 * time.Second

	// clusterCAPersistRetryBaseDelay is the first backoff interval between
	// retries of a transient not-leader read.
	clusterCAPersistRetryBaseDelay = 100 * time.Millisecond

	// clusterCAPersistRetryMaxDelay caps the backoff interval, doubled on
	// each retry starting from clusterCAPersistRetryBaseDelay.
	clusterCAPersistRetryMaxDelay = 2 * time.Second
)

// clusterCABootstrapCertPEM returns the in-memory CA certificate to offer
// the built-in cluster CA provider as bootstrap material, or nil for a
// BYO-TLS bundle (bundle.ExplicitTLS): there, bundle.CACertPEM is the
// operator's own trust anchor, never material this process generated, and
// must never be adopted as Key A. See lifecycle.Infra.NoClusterCAKey, which
// this node also sets so the built-in provider is never even constructed.
func clusterCABootstrapCertPEM(bundle *TLSBundle) []byte {
	if bundle.ExplicitTLS {
		return nil
	}
	return bundle.CACertPEM
}

// clusterCABootstrapKeyPEM is clusterCABootstrapCertPEM's counterpart for
// the CA private key. bundle.CAKeyPEM is already empty for an ExplicitTLS
// bundle -- loadTLSFromFiles never populates it -- but withholding it
// explicitly here keeps the two helpers symmetric and independent of that
// detail.
func clusterCABootstrapKeyPEM(bundle *TLSBundle) []byte {
	if bundle.ExplicitTLS {
		return nil
	}
	return bundle.CAKeyPEM
}

// awaitClusterCACertificate calls provider.Certificate, retrying with
// bounded exponential backoff while the answer is a transient
// *service.NotLeaderError -- the system shard's leadership can still be
// settling immediately after waitForLeaderElection returns, even on a
// single-node shard, and this node's own read can lose that race. Any
// other error class (a corrupt record, a sealed barrier, no material at
// all) is returned immediately: waiting cannot resolve those, and retrying
// them would only slow down a boot that was always going to fail.
//
// Bounded by both ctx (so a shutdown signal during the retry loop is
// honored immediately) and deadline, measured from the first call: a
// genuinely stuck shard fails the boot rather than hanging it.
//
// A thin wrapper over lifecycle.AwaitClusterCACertificate: the retry logic
// itself is shared with every other composer (go-qrdb#591's review, B5's
// EstablishClusterCA), and this qrdbd-local name and signature are kept so
// existing tests in this package stay unchanged.
func awaitClusterCACertificate(ctx context.Context, provider cakey.Provider, deadline, baseDelay, maxDelay time.Duration) (*x509.Certificate, error) {
	return lifecycle.AwaitClusterCACertificate(ctx, provider, deadline, baseDelay, maxDelay)
}

// confirmClusterCAPersisted triggers the cluster CA (Key A) provider's
// lazy adopt-or-load (a Certificate call is enough; see
// cakey.SoftwareProvider's "material" accessor) and, once it succeeds,
// deletes the local ca-key.pem cache -- the file is a bootstrap-only
// artifact once the replicated store durably holds the same key.
//
// hadLocalKey records whether ca-key.pem existed on disk THIS boot (bundle
// loaded or just generated it); when false there is nothing to delete; a
// node past its first successful boot already has none. Such a node only
// loads Key A, so it waits for the key holder's write to replicate
// (lifecycle.AwaitReplicatedClusterCACertificate) instead of failing on it.
//
// A failure here is fatal: proceeding with the data plane up but no
// confirmed, durable cluster CA would let this node issue tenant logins
// while its own cluster identity was never made durable, and silently
// leaves ca-key.pem (if present) as the only copy of a key this process
// might not hold in memory on its next restart.
func confirmClusterCAPersisted(ctx context.Context, provider cakey.Provider, dataDir string, hadLocalKey bool) error {
	await := awaitClusterCACertificate
	if !hadLocalKey {
		await = lifecycle.AwaitReplicatedClusterCACertificate
	}
	if _, err := await(ctx, provider,
		clusterCAPersistRetryDeadline, clusterCAPersistRetryBaseDelay, clusterCAPersistRetryMaxDelay); err != nil {
		return &ClusterCAPersistError{Err: err}
	}
	if !hadLocalKey {
		return nil
	}

	lifecycle.RemoveClusterCAKeyCache(dataDir, slog.Default())
	return nil
}

// ClusterCAPersistError is returned when the cluster CA (Key A) provider's
// first use -- adopting in-memory bootstrap material into the replicated
// store, or loading what a prior boot already persisted -- fails.
type ClusterCAPersistError struct {
	Err error
}

// Error returns a human-readable description.
func (e *ClusterCAPersistError) Error() string {
	return "qrdbd: cluster CA persistence check failed: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *ClusterCAPersistError) Unwrap() error {
	return e.Err
}
