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

package peerstanding

import (
	"context"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TrackQUIC tracks an accepted QUIC connection by its client certificate
// until the connection ends. Close then closes it with code and reason, which
// are the ones the listener's own stop closes a connection with: the peer is
// not told why.
//
// A nil registry keeps nothing, and neither does a connection whose client
// presented no certificate: there is no peer to track it by.
func (r *Registry) TrackQUIC(conn *quic.Conn, code quic.ApplicationErrorCode, reason string) {
	if r == nil {
		return
	}
	certs := conn.ConnectionState().TLS.PeerCertificates
	if len(certs) == 0 {
		return
	}
	untrack := r.Track(user.ComputeSPKIThumbprint(certs[0]), func(error) error {
		return conn.CloseWithError(code, reason)
	})
	context.AfterFunc(conn.Context(), untrack)
}
