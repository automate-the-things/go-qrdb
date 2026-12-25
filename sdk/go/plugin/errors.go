// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plugin

import (
	"errors"
	"fmt"

	pluginv1 "github.com/jeremyhahn/go-qrdb/sdk/go/proto/plugin/v1"
)

// The reasons a plugin does not run. Match them with errors.Is; the
// RefusedError around one says what was refused.
var (
	// ErrManifest: the host does not accept the manifest.
	ErrManifest = errors.New("the manifest is not accepted")
	// ErrContractVersion: the host's contract version is outside the range the
	// manifest names.
	ErrContractVersion = errors.New("the contract version is not supported")
	// ErrDisabled: the plugin is switched off by configuration.
	ErrDisabled = errors.New("the plugin is disabled")
	// ErrUnmet: something the plugin requires is absent.
	ErrUnmet = errors.New("a requirement is not met")
	// ErrRegistrationClosed: registration is over.
	ErrRegistrationClosed = errors.New("registration is closed")
)

// RefusedError reports a plugin that does not run and why.
type RefusedError struct {
	// Reason is one of the errors above, or another error for a reason this
	// SDK does not know.
	Reason error
	// Detail is what was refused, for a person to read.
	Detail string
}

func (e *RefusedError) Error() string {
	if e.Detail == "" {
		return fmt.Sprintf("plugin refused: %v", e.Reason)
	}
	return fmt.Sprintf("plugin refused: %v: %s", e.Reason, e.Detail)
}

// Unwrap returns Reason.
func (e *RefusedError) Unwrap() error { return e.Reason }

func refusedError(r *pluginv1.Refused) *RefusedError {
	e := &RefusedError{Detail: r.GetDetail()}
	switch r.GetReason() {
	case pluginv1.Refusal_REFUSAL_MANIFEST:
		e.Reason = ErrManifest
	case pluginv1.Refusal_REFUSAL_CONTRACT_VERSION:
		e.Reason = ErrContractVersion
	case pluginv1.Refusal_REFUSAL_DISABLED:
		e.Reason = ErrDisabled
	case pluginv1.Refusal_REFUSAL_UNMET:
		e.Reason = ErrUnmet
	case pluginv1.Refusal_REFUSAL_REGISTRATION_CLOSED:
		e.Reason = ErrRegistrationClosed
	default:
		e.Reason = fmt.Errorf("the host gave reason %v", r.GetReason())
	}
	return e
}
