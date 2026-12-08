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
