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

package node

import "github.com/jeremyhahn/go-qrdb/pkg/credentials"

// WithCredentialKeyWrapper selects the key-wrap strategy that wraps the
// credential data key (credentials.NewSoftwareKeyWrapper, or a KeyWrapper
// backed by an HSM or KMS). Without it, the node uses the software strategy
// with a key-encryption key kept in the credential store. A node that
// restarts under a different strategy refuses credential reads with
// credentials.ErrKeyWrapStrategyMismatch.
func WithCredentialKeyWrapper(w credentials.KeyWrapper) NodeOption {
	return func(o *nodeOptions) { o.credentialKeyWrapper = w }
}
