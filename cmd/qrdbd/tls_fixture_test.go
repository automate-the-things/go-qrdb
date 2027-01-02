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

package main

import "github.com/jeremyhahn/go-qrdb/pkg/clustertls"

// generateCATLS is a test fixture: an ephemeral ECDSA P-256 CA and a leaf
// certificate signed by it, assembled into a TLSBundle the way the daemon
// assembles cluster material. When nodeURI is provided it is embedded as a
// URI SAN. The daemon itself resolves its TLS through resolveTLS.
func generateCATLS(nodeURI ...string) (*TLSBundle, error) {
	m, err := clustertls.GenerateCABundle(nodeURI...)
	if err != nil {
		return nil, err
	}
	return tlsBundleFromMaterial(m)
}
