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

import "context"

// inProcessClaimKey marks a context whose share claim arrives in process.
type inProcessClaimKey struct{}

// WithInProcessClaim marks ctx as carrying a share claim made in process --
// by the embedded transport -- where no TLS connection exists to present the
// holder's certificate. Such a claim is bound to the holder's enrolled
// certificate and released only for a signature over the fresh claim nonce
// made with that certificate's key: the proof of possession the mtls quorum
// factor verifies. Only the embedded transport sets it; a network transport
// never does, and keeps requiring the certificate on the connection.
func WithInProcessClaim(ctx context.Context) context.Context {
	return context.WithValue(ctx, inProcessClaimKey{}, true)
}

// claimCertificate is the certificate thumbprint a claim is bound to: the one
// presented on the connection, or -- for an in-process claim presenting none
// -- the holder's enrolled certificate. A presented certificate is always
// checked, in process or not; the binding never replaces it. completeClaim
// then requires the nonce signature by that certificate's key either way.
func claimCertificate(ctx context.Context, presented, enrolled string) string {
	if presented == "" && InProcessClaim(ctx) {
		return enrolled
	}
	return presented
}

// InProcessClaim reports whether ctx was marked by WithInProcessClaim.
func InProcessClaim(ctx context.Context) bool {
	v, _ := ctx.Value(inProcessClaimKey{}).(bool)
	return v
}
