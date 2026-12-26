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
