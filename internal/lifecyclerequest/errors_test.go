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

package lifecyclerequest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestErrors_NameTheirSubject(t *testing.T) {
	for want, err := range map[string]error{
		`lifecycle request: the authorizer is required`:                                    &AuthorizerRequiredError{},
		`lifecycle request: malformed kind name "A"`:                                       &MalformedNameError{RoleKind, "A"},
		`lifecycle request: source "crm" is already registered`:                            &AlreadyRegisteredError{RoleSource, "crm"},
		`lifecycle request: source "tenant" is built in`:                                   &BuiltInSourceError{SourceTenant},
		`lifecycle request: unknown reason "spite"`:                                        &UnknownError{RoleReason, "spite"},
		`lifecycle request: the grant of source "crm" names no action`:                     &EmptyGrantError{"crm", RoleAction},
		`lifecycle request: source "crm" has an invalid limit of 0 targets in 1h0m0s`:      &InvalidLimitError{"crm", Limit{Window: time.Hour}},
		`lifecycle request: source "guard" acts as a plugin and has no limit`:              &LimitRequiredError{"guard"},
		`lifecycle request: source "manual" is off`:                                        &ManualOffError{},
		`lifecycle request: caller may not act as source "crm": no authenticated identity`: &NotSourceError{"crm", errNoIdentity},
		`lifecycle request: source "crm" may not ask "delete" on kind "tenant"`:            &ActionNotGrantedError{"crm", ActionDelete, KindTenant},
		`lifecycle request: source "crm" may not give reason "abuse"`:                      &ReasonNotGrantedError{"crm", ReasonAbuse},
	} {
		assert.EqualError(t, err, want)
	}
}
