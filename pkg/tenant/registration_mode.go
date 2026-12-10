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

package tenant

import (
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// RegistrationMode is a tenant's account registration mode (SPEC row
// registration-policy, docs/identity-rbac/registration.md).
type RegistrationMode string

const (
	// RegistrationModeInviteOnly admits no unauthenticated account
	// creation: accounts come from admin create and invitations. It is the
	// default.
	RegistrationModeInviteOnly RegistrationMode = "invite_only"

	// RegistrationModeOpen lets an unauthenticated caller create their own
	// account in the tenant with the public Register verb.
	RegistrationModeOpen RegistrationMode = "open"

	// RegistrationModeInherit is accepted only in a TenantPatch: it clears
	// the tenant's own value so the tenant inherits the node default
	// (auth.registration_mode). It is never stored.
	RegistrationModeInherit RegistrationMode = "inherit"
)

// ErrInvalidRegistrationMode is returned for a registration mode other
// than invite_only, open or (in a patch) inherit.
var ErrInvalidRegistrationMode = errors.New("tenant: registration mode must be \"invite_only\", \"open\" or \"inherit\"")

// ErrSystemTenantRegistrationOpen is returned when a patch would set the
// system tenant's registration mode to open: the operator tenant is always
// invite_only, so strangers never get accounts beside the platform
// operators.
var ErrSystemTenantRegistrationOpen = errors.New("tenant: the system tenant is always invite_only; registration cannot be opened on it")

// ParseRegistrationMode parses a mode named in a request: invite_only,
// open or inherit. Anything else, empty included, is
// ErrInvalidRegistrationMode.
func ParseRegistrationMode(s string) (RegistrationMode, error) {
	switch m := RegistrationMode(s); m {
	case RegistrationModeInviteOnly, RegistrationModeOpen, RegistrationModeInherit:
		return m, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidRegistrationMode, s)
	}
}

// validateRegistrationMode checks a patch's RegistrationMode: empty leaves
// the value unchanged; otherwise it must parse, and open is refused on the
// system tenant.
func validateRegistrationMode(tenantID string, mode RegistrationMode) error {
	if mode == "" {
		return nil
	}
	if _, err := ParseRegistrationMode(string(mode)); err != nil {
		return err
	}
	if mode == RegistrationModeOpen && tenantid.IsSystem(tenantID) {
		return ErrSystemTenantRegistrationOpen
	}
	return nil
}

// applyRegistrationMode writes a validated patch value onto the record:
// inherit clears the stored value, any other non-empty value is stored.
func applyRegistrationMode(info *TenantInfo, mode RegistrationMode) {
	switch mode {
	case "":
	case RegistrationModeInherit:
		info.RegistrationMode = ""
	default:
		info.RegistrationMode = mode
	}
}

// EffectiveRegistrationMode resolves the mode that governs Register for a
// tenant: the system tenant is always invite_only; otherwise the tenant's
// own stored value when set, else the node default. A node default other
// than open (empty included) resolves to invite_only, so the resolution
// fails closed.
func EffectiveRegistrationMode(tenantID string, stored, nodeDefault RegistrationMode) RegistrationMode {
	if tenantid.IsSystem(tenantID) {
		return RegistrationModeInviteOnly
	}
	switch stored {
	case RegistrationModeOpen, RegistrationModeInviteOnly:
		return stored
	}
	if nodeDefault == RegistrationModeOpen {
		return RegistrationModeOpen
	}
	return RegistrationModeInviteOnly
}

// RegistrationSetting is a tenant's registration mode as
// GetTenantRegistrationMode reports it: the value the tenant set, and the
// mode that governs Register, so a reader can tell "inherited" from "set".
type RegistrationSetting struct {
	TenantID string `json:"tenant_id"`
	// Mode is the tenant's own value: invite_only, open, or inherit when
	// the tenant follows the node default.
	Mode RegistrationMode `json:"mode"`
	// Effective is the mode Register enforces: invite_only or open.
	Effective RegistrationMode `json:"effective"`
}

// DescribeRegistration reports info's registration setting under the node
// default nodeDefault.
func DescribeRegistration(info *TenantInfo, nodeDefault RegistrationMode) RegistrationSetting {
	mode := info.RegistrationMode
	if mode == "" {
		mode = RegistrationModeInherit
	}
	return RegistrationSetting{
		TenantID:  info.ID,
		Mode:      mode,
		Effective: EffectiveRegistrationMode(info.ID, info.RegistrationMode, nodeDefault),
	}
}
