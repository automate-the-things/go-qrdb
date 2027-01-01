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

package rest

import (
	"crypto/tls"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/nodeintro"
)

// TestClusterIntroductionTLS_NegotiatesTheNodeWireVersion proves that the
// listener of a server with the node-to-node service selects the service's
// wire version and serves the request on that connection, that a caller with
// another version of it is refused by the handshake, and that a client of the
// API is served as before.
func TestClusterIntroductionTLS_NegotiatesTheNodeWireVersion(t *testing.T) {
	say := func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, r.TLS.NegotiatedProtocol) }
	for name, tc := range map[string]struct {
		formation, introduction http.HandlerFunc
		method, path            string
	}{
		"formation":    {formation: say, method: http.MethodGet, path: nodeintro.FormationPath},
		"introduction": {introduction: say, method: http.MethodPost, path: nodeintro.IntroductionPath},
	} {
		t.Run(name, func(t *testing.T) {
			tlsCfg, pool := generateTestTLSConfig(t)
			srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
				WithTLS(tlsCfg), WithClusterNodeService(tc.formation, tc.introduction))
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(srv.Stop)
			ask := func(proto string) (string, error) {
				client := &http.Client{Transport: &http.Transport{
					DisableKeepAlives: true,
					TLSClientConfig: &tls.Config{
						MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: "localhost", NextProtos: []string{proto},
					},
				}}
				req, err := http.NewRequestWithContext(t.Context(), tc.method, "https://"+srv.Addr()+tc.path, http.NoBody)
				if err != nil {
					t.Fatal(err)
				}
				resp, err := client.Do(req)
				if err != nil {
					return "", err
				}
				defer func() { _ = resp.Body.Close() }()
				body, err := io.ReadAll(resp.Body)
				return string(body), err
			}
			for _, proto := range []string{nodeintro.ProtocolV1, "http/1.1"} {
				if got, err := ask(proto); err != nil || got != proto {
					t.Errorf("a caller offering %s was served over %q, %v", proto, got, err)
				}
			}
			if got, err := ask("qrdb-node/0"); err == nil || !strings.Contains(err.Error(), "no application protocol") {
				t.Errorf("a caller offering qrdb-node/0 = %q, %v; want the no_application_protocol alert", got, err)
			}
		})
	}
}
