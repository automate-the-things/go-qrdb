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

package group

import (
	"encoding/json"
	"errors"
	"math"
	"testing"
)

const memberServiceID = "7d9f2c5e-3a61-4b8e-9a51-0c6f2d1e8b47"

func TestMemberID_JSON(t *testing.T) {
	type request struct {
		UserID MemberID `json:"userID,omitempty"`
	}
	raw, err := json.Marshal(request{UserID: math.MaxUint64})
	if err != nil || string(raw) != `{"userID":"18446744073709551615"}` {
		t.Fatalf("marshal = %s, %v", raw, err)
	}
	var got request
	if err := json.Unmarshal(raw, &got); err != nil || got.UserID != math.MaxUint64 {
		t.Errorf("unmarshal = %+v, %v", got, err)
	}
	for _, body := range []string{`{}`, `{"userID":null}`} {
		var none request
		if err := json.Unmarshal([]byte(body), &none); err != nil || none.UserID != 0 {
			t.Errorf("unmarshal %s = %+v, %v", body, none, err)
		}
	}
	var invalid *ValidationError
	if err := json.Unmarshal([]byte(`{"userID":7}`), &got); !errors.As(err, &invalid) {
		t.Errorf("a number = %v, want *ValidationError", err)
	}
}

func TestMemberID_RefusesAServicePrincipal(t *testing.T) {
	for _, id := range []string{memberServiceID, "", "-1", "18446744073709551616"} {
		var refused *MemberNotUserError
		if _, err := ParseMemberID(id); !errors.As(err, &refused) || refused.ID != id {
			t.Errorf("ParseMemberID(%q) = %v, want *MemberNotUserError", id, err)
		}
		var m MemberID
		if err := json.Unmarshal([]byte(`"`+id+`"`), &m); !errors.As(err, &refused) || m != 0 {
			t.Errorf("unmarshal %q = %d, %v, want *MemberNotUserError", id, m, err)
		}
	}
}
