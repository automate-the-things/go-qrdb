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

package ceremony

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestErrorMessages pins the message of each typed error no path in the
// package's other tests renders, so an operator-facing string cannot drift
// silently.
func TestErrorMessages(t *testing.T) {
	cause := errors.New("boom")
	tests := map[string]struct {
		err  error
		want string
	}{
		"IssueCertKeyError": {
			err:  &IssueCertKeyError{Field: "a public key"},
			want: "ceremony: certificate issuance requires a public key",
		},
		"NilCeremonyCAProviderError": {
			err:  &NilCeremonyCAProviderError{},
			want: "ceremony: nil cakey.Provider",
		},
		"ProviderCASignerError": {
			err:  &ProviderCASignerError{Err: cause},
			want: "ceremony: resolving the CA signer failed: boom",
		},
		"ProviderCACertificateError": {
			err:  &ProviderCACertificateError{Err: cause},
			want: "ceremony: resolving the CA certificate failed: boom",
		},
		"SystemBarrierCredentialMismatchError": {
			err:  &SystemBarrierCredentialMismatchError{Cause: cause},
			want: "ceremony: system barrier is already unsealed under a different credential: boom",
		},
		"HolderLimitReachedError": {
			err:  &HolderLimitReachedError{Total: 3},
			want: "ceremony: all 3 share holders the barrier is split to are enrolled; no more can be enrolled before it is initialized",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.err.Error())
		})
	}
}

// TestErrorUnwrap checks that each wrapping error exposes its cause to
// errors.Is, and that a different error does not match.
func TestErrorUnwrap(t *testing.T) {
	cause := errors.New("boom")
	other := errors.New("other")
	tests := map[string]error{
		"ProviderCASignerError":                &ProviderCASignerError{Err: cause},
		"ProviderCACertificateError":           &ProviderCACertificateError{Err: cause},
		"SystemBarrierCredentialMismatchError": &SystemBarrierCredentialMismatchError{Cause: cause},
	}
	for name, err := range tests {
		t.Run(name, func(t *testing.T) {
			assert.ErrorIs(t, err, cause)
			assert.NotErrorIs(t, err, other)
		})
	}
}
