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

package entity_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

func TestAlreadyRegisteredError_Error(t *testing.T) {
	e := &entity.AlreadyRegisteredError{EntityType: "users"}
	want := "entity: already registered with different type: users"
	if got := e.Error(); got != want {
		t.Errorf("AlreadyRegisteredError.Error() = %q, want %q", got, want)
	}
}

func TestInvalidRegistrationError_Error(t *testing.T) {
	tests := []struct {
		name string
		err  *entity.InvalidRegistrationError
		want string
	}{
		{
			name: "missing EntityType",
			err:  &entity.InvalidRegistrationError{Field: "EntityType", Reason: "must not be empty"},
			want: "entity: invalid registration: EntityType: must not be empty",
		},
		{
			name: "missing StructType",
			err:  &entity.InvalidRegistrationError{Field: "StructType", Reason: "must not be nil"},
			want: "entity: invalid registration: StructType: must not be nil",
		},
		{
			name: "missing Fields",
			err:  &entity.InvalidRegistrationError{Field: "Fields", Reason: "must not be empty"},
			want: "entity: invalid registration: Fields: must not be empty",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("InvalidRegistrationError.Error() = %q, want %q", got, tc.want)
			}
		})
	}
}
