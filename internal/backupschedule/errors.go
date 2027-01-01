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

package backupschedule

import "fmt"

// claimLostError reports that this member does not hold the claim it acts
// under: another member took it over, or it was released.
type claimLostError struct {
	claim claimName
	// holder is the member that holds the claim now, or empty when none does.
	holder string
}

func (e *claimLostError) Error() string {
	if e.holder == "" {
		return fmt.Sprintf("backup schedule: the %s claim is no longer held", e.claim)
	}
	return fmt.Sprintf("backup schedule: the %s claim is held by member %q", e.claim, e.holder)
}

// storeError reports a failed operation on the claims or the run records. For
// a write, the outcome is unknown unless the error matches
// kvstore.ErrNotApplied.
type storeError struct {
	op  string
	key string
	err error
}

func (e *storeError) Error() string {
	return fmt.Sprintf("backup schedule: %s %q: %v", e.op, e.key, e.err)
}

func (e *storeError) Unwrap() error { return e.err }

// recordError reports a run record that is refused, with the field that is
// wrong.
type recordError struct {
	field  string
	reason string
}

func (e *recordError) Error() string {
	return fmt.Sprintf("backup schedule: run record: %s %s", e.field, e.reason)
}
