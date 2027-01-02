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

package auth

import (
	"slices"
	"strings"
)

// The permitted-authentication-method vocabulary.
//
// A user's permitted-method policy (user.User.AuthMethods) is a list of these
// tokens, and CheckAuthMethod in auth/middleware compares the method that
// authenticated a request against it. qrdb defines the tokens so that every
// layer running a login ceremony spells a method the same way: two spellings
// of one method are two permissions, and a policy written with one silently
// refuses the other.
//
// MethodMTLS, the token the built-in mTLS authenticator reports, is declared
// beside that authenticator in mtls.go. The three below name login ceremonies.
// The embedded login client enforces the policy for each of them once the
// host's verifier has accepted the proof; a host that runs a ceremony of its
// own enforces it through CheckAuthMethod.
//
// A method is a WAY IN, not an enrolled factor. AuthFactorPIV, AuthFactorFIDO2
// and AuthFactorPKCS11 record what an account has enrolled, and the policy is
// kept separate from them on purpose (see user.User.AuthMethods). That is why
// there is no "fido2" method: a FIDO2 authenticator is presented through the
// WebAuthn ceremony, so MethodWebAuthn is its one spelling.
const (
	// MethodPIV is the token for a PIV smart-card login. It is distinct from
	// MethodMTLS even though both prove possession of a certificate key: a
	// PIV login is a challenge-response ceremony against an enrolled card,
	// and sharing one token would make a policy that permits one permit both.
	MethodPIV = "piv"

	// MethodWebAuthn is the token for a WebAuthn (FIDO2 authenticator) login.
	MethodWebAuthn = "webauthn"

	// MethodPKCS11 is the token for a login with a key held in a PKCS#11
	// token. It is distinct from MethodPIV and MethodMTLS, so a policy can
	// permit one without the others.
	MethodPKCS11 = "pkcs11"
)

// builtinAuthMethods are the method tokens qrdb defines. A node's full
// vocabulary is this set plus the Name() of every authenticator in ITS chain;
// the auth middleware owns that union (AuthMiddleware.IsAuthMethod) and hands
// it to the node's user store. There is deliberately no process-wide
// registry: two nodes in one process have two chains, and a method one of
// them can authenticate must not become writable on the other.
var builtinAuthMethods = map[string]struct{}{
	MethodMTLS:     {},
	MethodPIV:      {},
	MethodWebAuthn: {},
	MethodPKCS11:   {},
}

// CanonicalAuthMethod is the form in which method names are stored and
// compared: trimmed and lowercased. It does NOT validate against any
// vocabulary — it is also the comparison the authentication gate applies to a
// stored policy, and an entry written before the vocabulary was enforced must
// still match the method it names.
func CanonicalAuthMethod(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

// IsBuiltinAuthMethod reports whether name is one of qrdb's own method tokens.
// It compares exactly; canonicalize the name first.
func IsBuiltinAuthMethod(name string) bool {
	_, ok := builtinAuthMethods[name]
	return ok
}

// BuiltinAuthMethods returns qrdb's own method tokens, sorted.
func BuiltinAuthMethods() []string {
	out := make([]string, 0, len(builtinAuthMethods))
	for m := range builtinAuthMethods {
		out = append(out, m)
	}
	slices.Sort(out)
	return out
}
