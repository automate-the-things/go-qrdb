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

package keydelivery

import "slices"

// ProtocolV1 is the TLS ALPN identifier (RFC 7301) of the first key-delivery
// wire version: an HTTP/1.1 POST of a JSON Envelope to /v1/cluster/keydelivery
// on the REST listener, answered with a JSON acknowledgement.
const ProtocolV1 = "qrdb-keydelivery/1"

// Protocols is the ordered list of TLS ALPN identifiers a key-delivery peer
// offers and accepts, current first. It is the wire-version negotiation of
// the key-delivery channel (SPEC row rolling-upgrades, clause (2)): a release
// that changes the envelope or its framing prepends its new identifier and
// keeps exactly the previous one, which the release after deletes (ruling
// 913, engineering note Q4). A sender that offers none of these is refused by
// crypto/tls with the no_application_protocol alert (120), never a decode
// failure. Callers must not modify it.
var Protocols = []string{ProtocolV1}

// Negotiated reports whether proto, a connection's negotiated ALPN protocol,
// is one of Protocols.
func Negotiated(proto string) bool {
	return slices.Contains(Protocols, proto)
}
