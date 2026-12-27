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

// Package secret is the config-time secret-REFERENCE resolution SPI for the
// platform stack. It is NOT a secret store — it persists nothing. Its job is to
// turn references found in configuration (e.g. `password: "credential://ca-key"`)
// into plaintext values at boot, so binaries never embed secrets and never
// hand-roll their own secret-injection logic.
//
// # Store vs. resolver
//
// The actual storage of named, versioned, rotatable credentials lives in the
// credential store (go-qrdb pkg/service CredentialService). This package sits
// ON TOP of that store: the built-in `credential://` resolver fetches values
// FROM the credential store via a CredentialRetrieveFunc. Other schemes resolve
// from a literal, a KMS, or by generating a value. So "credential" = storage;
// "secret" = the reference-resolution framework that can pull from it.
//
// # The three pieces
//
//   - SecretResolver — the plug-in interface. A resolver claims a URI scheme
//     (CanResolve / Scheme) and turns a raw reference into a SecretValue
//     (Resolve). SecretValue holds the resolved plaintext plus a ResolvedStrategy
//     tag; callers must Clear() it when done.
//   - ResolverRegistry — ordered dispatch. Register resolvers; Resolve consults
//     them in registration order and uses the first whose CanResolve matches.
//     The fallback is StrategyLiteral (the value is used verbatim).
//   - ConfigProcessor (walker.go) — reflects over a config struct, finds the
//     fields holding `scheme://ref` references, and resolves each through the
//     registry. A SecretValue field is the protected target: the plaintext is
//     sealed into that field's own enclave and never becomes a Go string. A
//     plain string field is the deprecated target: the plaintext is written
//     back over the reference and rests in the heap for the process lifetime.
//     WithNoPlaintextStrings() refuses the plain target and reports the fields
//     that still use it, which is the migration path onto SecretValue.
//     WithFailClosed() makes Process return ErrUnresolvedSecretURI if any
//     reference could not be resolved — the secure default for production boots.
//
// # Requiredness is a property of the target's TYPE
//
// Nothing in this package carries a "required" tag, because the choice of
// target type already says it. The walk reads requiredness off the declaration:
//
//   - A value-typed SecretValue field is REQUIRED, PROVIDED THE WALK REACHES
//     IT. A target that decoded to nothing — `password: null`, a bare
//     `password:`, or an absent key — is refused with UnresolvableTargetError,
//     and under WithFailClosed the boot fails with ErrUnresolvedSecretURI.
//     yaml.v3 zeroes a null destination without consulting the unmarshaler,
//     so UnmarshalYAML never sees those three cases and cannot reject them
//     itself; the walk closes that gap, so a required secret cannot be
//     deleted or nulled into a successful boot BY EMPTYING THE LEAF ITSELF.
//   - A *SecretValue field is OPTIONAL. An absent or null key leaves the
//     pointer nil, and processValue passes over a nil pointer without
//     descending into it. This is also the boundary of the guarantee above:
//     a value-typed SecretValue nested inside a nil pointer or absent map
//     entry is a leaf the walk never reaches at all, so deleting the WHOLE
//     containing section — rather than emptying the leaf inside it — is not
//     caught here, with or without WithFailClosed. This package walks the
//     config VALUE it is handed, not the TYPE against a schema, so it cannot
//     tell "this section is optional and was omitted" from "this section is
//     required and was deleted"; that is the consumer's own Validate(), the
//     same place it already checks that other required sections are present
//     (see docs/credentials/secret-resolution.md, "The boundary: requiredness
//     only for a leaf the walk reaches").
//   - A plain string field carries NO requiredness signal AT ALL, and this is
//     the one boundary worth stating out loud. An empty string is skipped
//     silently, in both processString and the map path, because an empty
//     string is indistinguishable from a field that was never meant to hold a
//     secret in the first place: the walk cannot tell "required secret that
//     went missing" from "ordinary string that is legitimately blank", and
//     guessing either way is worse than declining to guess. Requiredness for a
//     plain string target is therefore the CONSUMER's obligation, enforced in
//     its own Validate(), not something this package can or will detect.
//
// The practical consequence: a field that must hold a secret should be declared
// SecretValue rather than string. That is the secure target regardless, and it
// is the only one whose absence is caught here instead of at first use.
//
// # Scheme ownership across the stack
//
// This package defines the contract; each layer registers the resolvers for the
// schemes it owns. The contract is consumed downstream only through the SDK
// re-exports in go-qrdb/sdk/go/types_secret.go (ResolverRegistry,
// NewResolverRegistry, NewConfigProcessor, NewCredentialResolver, ...), never by
// importing this package directly.
//
//	scheme            owner         resolves to
//	----------------  ------------  -------------------------------------------
//	credential://     go-qrdb       a value from the credential store
//	literal://        go-qrdb       the verbatim value (also the no-scheme default)
//	kms://            go-quicbaas   a value sealed by a local KMS strategy
//	remote-kms://     go-quicbaas   a value from a remote KMS
//	autogen://        go-quicbaas   a freshly generated value (persisted on first use)
//	encrypted://      go-trusted-platform  a value decrypted via the platform barrier
//	idevid://         go-trusted-platform  a value bound to the device IDevID
//
// New schemes are added by implementing SecretResolver in the owning layer and
// registering it into the registry the layer builds at startup — no change to
// this package is required.
package secret
