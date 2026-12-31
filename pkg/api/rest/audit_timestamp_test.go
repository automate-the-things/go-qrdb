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

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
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

func TestAuditQuery_RefusesATimestampSuffix(t *testing.T) {
	srv := NewServer(nil, nil, "127.0.0.1:0", WithAuditLogger(&stubAuditLogger{}))
	query := func(param, value string) int {
		rec := httptest.NewRecorder()
		target := "/v1/audit/events?" + url.Values{param: {value}}.Encode()
		srv.handleAuditQuery(rec, httptest.NewRequest(http.MethodGet, target, nil))
		return rec.Code
	}
	for _, param := range []string{"from", "to"} {
		for _, value := range suffixedTimestamps {
			if got := query(param, value); got != http.StatusBadRequest {
				t.Errorf("%s=%s: status %d, want 400", param, value, got)
			}
			plain, _, _ := strings.Cut(value, "[")
			if got := query(param, plain); got != http.StatusOK {
				t.Errorf("%s=%s: status %d, want 200", param, plain, got)
			}
		}
	}
}

func TestUpdateUser_RefusesALastAuthSuffix(t *testing.T) {
	updates := 0
	srv := newAuthServer(&mockUserService{
		updateUserFn: func(context.Context, *user.UpdateUserRequest) (*user.User, error) {
			updates++
			return testUser(), nil
		},
	}, nil, nil)
	for _, value := range suffixedTimestamps {
		body := `{"last_auth":` + strconv.Quote(value) + `}`
		rec := httptest.NewRecorder()
		srv.dispatch(rec, httptest.NewRequest(http.MethodPut, "/users/1001", strings.NewReader(body)))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("last_auth %s: status %d, want 400", value, rec.Code)
		}
	}
	if updates != 0 {
		t.Errorf("%d updates reached the service with a suffixed timestamp", updates)
	}

	rec := httptest.NewRecorder()
	body := `{"last_auth":"2026-01-01T00:00:00+01:00"}`
	srv.dispatch(rec, httptest.NewRequest(http.MethodPut, "/users/1001", strings.NewReader(body)))
	if rec.Code != http.StatusOK || updates != 1 {
		t.Errorf("last_auth without a suffix: status %d and %d updates, want 200 and 1", rec.Code, updates)
	}
}
