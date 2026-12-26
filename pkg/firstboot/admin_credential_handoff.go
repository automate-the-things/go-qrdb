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

package firstboot

import (
	"bytes"
	"context"
	"crypto/x509"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// ResolveAdminCertForFirstBoot resolves the bootstrap admin's certificate
// for first boot to bind, from the durable hand-off ceremony-initialize
// wrote to store (go-qrdb#548). It is the shared "Phase 2.5" every
// composition in this stack runs between ceremony-initialize and first
// boot's own Initialize/BootstrapSystem call: cmd/qrdbd's runFirstBoot,
// sdk/go/node's FirstBootWithCeremony, and any future composer, so the
// resolution logic exists exactly once.
//
// Under auth.MTLSBindingRequired this is a BOUNDED WAIT
// (AwaitPendingAdminCert): the pending record may not have replicated to
// this node yet (it was written on whichever node ran the ceremony), or the
// admin may already be bound (nothing to do, both report (nil, nil)).
// Under any other policy it is a single, opportunistic, non-blocking read:
// a pending record is never REQUIRED outside "required", so a deployment
// that opted out never waits on it, and its absence is not an error.
//
// A nil store resolves to (nil, nil) unconditionally -- a composer with no
// cluster-wide store (a single-process evaluation that already set
// Dependencies.AdminCertPEM/.CA/.Binder itself) has nothing to resolve here.
func ResolveAdminCertForFirstBoot(ctx context.Context, store PendingAdminCertStore, users AdminLookup, policy auth.MTLSBindingPolicy, timeout time.Duration) ([]byte, error) {
	if store == nil {
		return nil, nil
	}
	if policy == auth.MTLSBindingRequired {
		return AwaitPendingAdminCert(ctx, store, users, timeout)
	}
	certPEM, err := store.Get(ctx, PendingAdminCertKey)
	// A consumed-marker record, or any error/empty read, is "nothing to
	// resolve" -- never a certificate (go-qrdb#560 review B2). Without
	// this check, a record ClearPendingAdminCert already marked consumed
	// is handed back to first boot VERBATIM as if "consumed" (the literal
	// bytes ClearPendingAdminCert writes) were real PEM, which
	// AwaitPendingAdminCert's own bounded-wait branch already guards
	// against -- this mirrors that same check for the non-blocking read.
	if err != nil || len(certPEM) == 0 || bytes.Equal(certPEM, pendingAdminCertConsumedMarker) {
		return nil, nil
	}
	return certPEM, nil
}

// AdminCertPoolFromCABundle builds the trust anchor pool
// Dependencies.AdminCertPool chains the resolved admin certificate against,
// from a PEM-encoded CA bundle (ordinarily ceremony.CeremonyCA.CABundle()).
// Returns nil for an empty bundle or one with no parseable certificate --
// the caller falls back to whatever default pool resolution it already has,
// exactly as an empty AdminCertPool always has.
func AdminCertPoolFromCABundle(caBundlePEM []byte) *x509.CertPool {
	if len(caBundlePEM) == 0 {
		return nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBundlePEM) {
		return nil
	}
	return pool
}
