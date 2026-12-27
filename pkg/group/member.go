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
	"strconv"
)

// MemberID names a member of a group. A member is a user account: a service
// principal, managed by its creator or not, never joins a group, and its
// record id is refused with *MemberNotUserError wherever a member is named.
// JSON carries it as a decimal string.
type MemberID uint64

// ParseMemberID returns the user account id names.
func ParseMemberID(id string) (MemberID, error) {
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return 0, &MemberNotUserError{ID: id}
	}
	return MemberID(n), nil
}

// MarshalJSON writes the id as a decimal string.
func (m MemberID) MarshalJSON() ([]byte, error) {
	return []byte(`"` + strconv.FormatUint(uint64(m), 10) + `"`), nil
}

// UnmarshalJSON reads a decimal string.
func (m *MemberID) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	var id string
	if err := json.Unmarshal(data, &id); err != nil {
		return &ValidationError{Field: "userID", Reason: "a user id is a decimal string"}
	}
	parsed, err := ParseMemberID(id)
	if err != nil {
		return err
	}
	*m = parsed
	return nil
}
