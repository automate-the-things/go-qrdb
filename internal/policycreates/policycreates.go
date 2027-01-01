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

// Package policycreates is the create count kept beside a tenant's ABAC
// policies. A create held to a quota is guarded on the count it read before
// it read the limit, so whatever moves the count makes that create read the
// limit and count the policies again.
package policycreates

import "strconv"

// Key holds the count in the tenant's own store, outside the prefix of the
// policies.
const Key = "__sys:abac_policy_creates"

// Next returns the count after current, the stored one (nil when none is
// stored yet). A stored value that is not a count is an error.
func Next(current []byte) ([]byte, error) {
	var n uint64
	if current != nil {
		var err error
		if n, err = strconv.ParseUint(string(current), 10, 64); err != nil {
			return nil, err
		}
	}
	return strconv.AppendUint(nil, n+1, 10), nil
}
