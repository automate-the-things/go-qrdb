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
