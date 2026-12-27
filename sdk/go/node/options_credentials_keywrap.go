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
// with a key-encryption key kept in the credential store. Each member of a
// cluster keeps its own wrapping of the data key, so members may use
// different strategies. A node that restarts under a different strategy
// refuses credential reads with credentials.ErrKeyWrapStrategyMismatch unless
// WithPreviousCredentialKeyWrapper names the strategy it used before.
func WithCredentialKeyWrapper(w credentials.KeyWrapper) NodeOption {
	return func(o *nodeOptions) { o.credentialKeyWrapper = w }
}

// WithPreviousCredentialKeyWrapper names the key-wrap strategy the node used
// before the one WithCredentialKeyWrapper gives it. At start the node
// replaces its wrapping of the system store's data key with one the current
// strategy makes; a tenant's store follows at its first use or at a
// RewrapCredentialKey call. Keep the previous strategy's key until
// CredentialKeyStatus names the current one for every store.
func WithPreviousCredentialKeyWrapper(w credentials.KeyWrapper) NodeOption {
	return func(o *nodeOptions) { o.previousCredentialKeyWrapper = w }
}
