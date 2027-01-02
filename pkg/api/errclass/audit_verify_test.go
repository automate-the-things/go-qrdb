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

package errclass

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// TestClassify_AuditVerifyConditions pins the class of each condition that
// stops an audit chain verification from being performed. None is a tamper
// verdict; that is a field of the report, never an error.
func TestClassify_AuditVerifyConditions(t *testing.T) {
	cases := []struct {
		err  error
		want Class
	}{
		{&audit.VerificationUnsupportedError{}, Unimplemented},
		{&audit.ConcurrentRotationError{Path: "audit.ndjson", Attempts: 3}, Unavailable},
		{&audit.FileLockedError{Path: "audit.ndjson"}, Unavailable},
		{&audit.VerificationBusyError{}, Unavailable},
		// A cancelled or expired verification classifies through the context
		// error it unwraps to.
		{&audit.VerificationCanceledError{Path: "audit.ndjson", Err: context.Canceled}, Canceled},
		{&audit.VerificationCanceledError{Path: "audit.ndjson", Err: context.DeadlineExceeded}, DeadlineExceeded},
		// A file the walk could not read is a server fault.
		{&audit.FileError{Path: "audit.ndjson", Err: errors.New("permission denied")}, Unclassified},
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("Classify(%T %v) = %v, want %v", tc.err, tc.err, got, tc.want)
		}
	}
}
