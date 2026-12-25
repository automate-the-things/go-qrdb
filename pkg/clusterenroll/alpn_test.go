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
	"crypto/tls"
	"net/http"
	"net/http/httptest"
)

// newEnrolTLSServer starts an httptest TLS server for h that offers
// "http/1.1" (the anchor fetch) and the enrolment protocols (JoinCSRHTTP),
// as an enrolling member's REST listener does, and serves both as HTTP/1.1.
func newEnrolTLSServer(h http.Handler) *httptest.Server {
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: append([]string{"http/1.1"}, Protocols...),
	}
	ServeProtocols(srv.Config)
	srv.StartTLS()
	return srv
}
