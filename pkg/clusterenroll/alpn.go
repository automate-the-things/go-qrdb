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

package clusterenroll

import (
	"net/http"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
)

// ProtocolV1 is the TLS ALPN identifier (RFC 7301) of the first cluster
// enrolment wire version over HTTPS: an HTTP/1.1 POST of a JSON JoinRequest
// to JoinHTTPPath on the REST listener, answered with a JSON JoinResponse.
// It sits beside the key-delivery identifiers (keydelivery.Protocols), which
// the same listener offers.
const ProtocolV1 = "qrdb-enroll/1"

// Protocols is the ordered list of TLS ALPN identifiers a joiner offers and
// the REST listener of an enrolling member accepts, current first. It is the
// wire-version negotiation of the cluster-enrolment channel (SPEC row
// rolling-upgrades, clause (2)): a release that changes the JoinRequest or
// JoinResponse or their framing prepends its new identifier and keeps
// exactly the previous one, which the release after deletes. A joiner that
// offers none of these is refused by crypto/tls with the
// no_application_protocol alert (120); a connection that negotiated another
// protocol (h2, http/1.1) or none is refused by the join route before it
// reads the CSR. Callers must not modify it.
var Protocols = []string{ProtocolV1}

// ProtocolChannel names the cluster-enrolment channel in a
// *clusterkeys.WireVersionError.
const ProtocolChannel = "cluster-enrolment"

// Negotiated reports whether proto, a connection's negotiated ALPN protocol,
// is one of Protocols.
func Negotiated(proto string) bool {
	return slices.Contains(Protocols, proto)
}

// joinNextProtos is the ALPN list a joiner offers: Protocols only, so a
// member that does not speak one of them refuses the handshake.
func joinNextProtos() []string {
	return slices.Clone(Protocols)
}

// ServeProtocols makes srv serve a TLS connection that negotiated one of
// Protocols as HTTP/1.1, the enrolment framing; srv's listener must offer
// them in its tls.Config.NextProtos. Call it before srv serves. The REST
// server registers Protocols together with the key-delivery ones through
// keydelivery.ServeHTTP1Protocols instead.
func ServeProtocols(srv *http.Server) {
	keydelivery.ServeHTTP1Protocols(srv, Protocols...)
}
