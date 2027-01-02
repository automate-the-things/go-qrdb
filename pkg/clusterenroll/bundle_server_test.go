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

// An SPKI-pinned HTTPS bootstrap server for tests. The SPKI bootstrapper
// returns the served body verbatim, which is what lets a test stand in for a
// member serving any bundle shape -- including the CA-key bundle an older
// release serves, which a node on this release must refuse.

package clusterenroll

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// bundleServer serves bundle over TLS at the path the SPKI
// bootstrapper fetches, and returns the bootstrap options that reach it
// (including the SPKI pin of its own serving certificate).
func bundleServer(t *testing.T, bundle []byte) BootstrapOptions {
	t.Helper()

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ca/bootstrap", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/pem-certificate-chain")
		_, _ = w.Write(bundle)
	})

	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)

	leaf := srv.Certificate()
	sum := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)

	return BootstrapOptions{
		SPKIPin:    hex.EncodeToString(sum[:]),
		ServerAddr: strings.TrimPrefix(srv.URL, "https://"),
	}
}
