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

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// suffixedTimestamps are Internet Extended Date/Time Format strings: an RFC 3339
// timestamp with the suffix RFC 9557 section 4.1 adds. No qrdb input takes the
// format, and a suffix that was dropped instead of refused would lose a tag the
// writer marked critical with "!", which section 3.3 forbids.
var suffixedTimestamps = []string{
	"2026-01-01T00:00:00Z[Europe/Paris]",
	"2026-01-01T00:00:00+01:00[+01:00]",
	"2026-01-01T00:00:00Z[u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!Europe/Paris][_foo=bar]",
}

func TestUpdateUser_RefusesALastAuthSuffix(t *testing.T) {
	updates := 0
	srv := newUserServer(&mockUserService{
		updateUserFn: func(context.Context, *user.UpdateUserRequest) (*user.User, error) {
			updates++
			return &user.User{ID: 1}, nil
		},
	})
	for _, value := range suffixedTimestamps {
		payload, err := json.Marshal(updateUserWireRequest{ID: 1, LastAuth: value})
		if err != nil {
			t.Fatal(err)
		}
		var refused *UnmarshalError
		if _, err := srv.handleUpdateUser(context.Background(), payload); !errors.As(err, &refused) {
			t.Errorf("last_auth %s: %v, want *UnmarshalError", value, err)
		}
	}
	if updates != 0 {
		t.Errorf("%d updates reached the service with a suffixed timestamp", updates)
	}

	payload, err := json.Marshal(updateUserWireRequest{ID: 1, LastAuth: "2026-01-01T00:00:00+01:00"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.handleUpdateUser(context.Background(), payload); err != nil || updates != 1 {
		t.Errorf("last_auth without a suffix: %v and %d updates, want no error and 1", err, updates)
	}
}
