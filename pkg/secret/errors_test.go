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

package secret_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
)

func TestInvalidSecretURIError_Error(t *testing.T) {
	e := &secret.InvalidSecretURIError{Raw: "bad://"}
	got := e.Error()
	if !strings.Contains(got, "bad://") {
		t.Errorf("Error() = %q, want to contain raw value", got)
	}
	if !strings.HasPrefix(got, "secret:") {
		t.Errorf("Error() = %q, want to start with 'secret:'", got)
	}
}

func TestSecretNotFoundError_Error(t *testing.T) {
	e := &secret.SecretNotFoundError{Scheme: "credential", Name: "db-pass"}
	got := e.Error()
	if !strings.Contains(got, "credential") || !strings.Contains(got, "db-pass") {
		t.Errorf("Error() = %q, want scheme and name in message", got)
	}
}

func TestResolutionFailedError_Error(t *testing.T) {
	inner := errors.New("timeout")
	e := &secret.ResolutionFailedError{Scheme: "kms", Raw: "kms://key", Err: inner}
	got := e.Error()
	if !strings.Contains(got, "kms") {
		t.Errorf("Error() = %q, want scheme in message", got)
	}
	if !strings.Contains(got, "timeout") {
		t.Errorf("Error() = %q, want inner error in message", got)
	}
}

func TestProcessorInputError_Error(t *testing.T) {
	e := &secret.ProcessorInputError{Msg: "config must not be nil"}
	got := e.Error()
	if !strings.HasPrefix(got, "secret: processor:") {
		t.Errorf("Error() = %q, want 'secret: processor:' prefix", got)
	}
}
