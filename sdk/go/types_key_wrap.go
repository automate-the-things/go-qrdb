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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/keywrap"

// ---------------------------------------------------------------------------
// Key-wrap seam
//
// The tenant data keys and the data key of every encrypted backup are wrapped
// by a key-encryption key a KeyWrapProvider holds. go-qrdb ships the software
// provider, which reads its keys from a key directory; an embedder that keeps
// them in hardware or a remote KMS implements KeyWrapProvider and passes it
// to sdk/go/server.WithKeyWrapProvider, or registers several in a
// KeyWrapRegistry for sdk/go/server.WithKeyWrapRegistry. (Aliases
// pkg/keywrap.)
// ---------------------------------------------------------------------------

// KeyWrapProvider wraps and unwraps a data key under the key-encryption key
// a reference names. (Aliases pkg/keywrap.Provider.)
type KeyWrapProvider = keywrap.Provider

// KeyWrapProviderFactory builds the provider a registry holds under an ID.
// (Aliases pkg/keywrap.ProviderFactory.)
type KeyWrapProviderFactory = keywrap.ProviderFactory

// KeyWrapRegistry resolves a provider ID to the factory registered for it.
// (Aliases pkg/keywrap.Registry.)
type KeyWrapRegistry = keywrap.Registry

// NewKeyWrapRegistry returns an empty registry: it holds no provider, the
// software one included, until one is registered. (Aliases
// pkg/keywrap.NewRegistry.)
var NewKeyWrapRegistry = keywrap.NewRegistry

// KeyWrapWrapFailedError reports a data key that could not be wrapped. It
// wraps the cause. (Aliases pkg/keywrap.WrapFailedError.)
type KeyWrapWrapFailedError = keywrap.WrapFailedError

// KeyWrapUnwrapFailedError reports a wrapped data key that did not
// authenticate: the wrong key-encryption key or altered bytes, which it does
// not tell apart. (Aliases pkg/keywrap.UnwrapFailedError.)
type KeyWrapUnwrapFailedError = keywrap.UnwrapFailedError

// KeyWrapProviderClosedError reports a call on a provider that was closed.
// (Aliases pkg/keywrap.ProviderClosedError.)
type KeyWrapProviderClosedError = keywrap.ProviderClosedError

// KeyWrapProviderNotRegisteredError reports a provider ID the registry holds
// no factory for. (Aliases pkg/keywrap.ProviderNotRegisteredError.)
type KeyWrapProviderNotRegisteredError = keywrap.ProviderNotRegisteredError

// KeyWrapProviderAlreadyRegisteredError reports a provider ID that is taken;
// Unregister it first to replace its factory. (Aliases
// pkg/keywrap.ProviderAlreadyRegisteredError.)
type KeyWrapProviderAlreadyRegisteredError = keywrap.ProviderAlreadyRegisteredError

// KeyWrapProviderRegisterError reports a registration with an empty ID or no
// factory. (Aliases pkg/keywrap.ProviderRegisterError.)
type KeyWrapProviderRegisterError = keywrap.ProviderRegisterError
