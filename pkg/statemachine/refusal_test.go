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

package statemachine

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestRefusalKind_NamesEverySubsystemRefusal pins the table that replaced the
// one catch-all encoding (go-qrdb#557), wrapped as a subsystem would return
// it, so a rule that only matched a bare value would be caught.
func TestRefusalKind_NamesEverySubsystemRefusal(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want protocol.AppErrorKind
	}{
		{&timeseries.NotCompiledError{}, protocol.AppErrorCapability},
		{&ServiceNotConfiguredError{Service: "lease"}, protocol.AppErrorCapability},
		{&lease.InvalidTTLError{TTL: 0}, protocol.AppErrorInvalid},
		{&lease.ExistsError{ID: 7}, protocol.AppErrorConflict},
		{&lease.LessorClosedError{}, protocol.AppErrorUnavailable},
		{&timeseries.InvalidMetricError{}, protocol.AppErrorInvalid},
		{&timeseries.InvalidTimestampError{}, protocol.AppErrorInvalid},
		{&timeseries.InvalidTimeRangeError{}, protocol.AppErrorInvalid},
		{&timeseries.ValidationError{}, protocol.AppErrorInvalid},
		{&timeseries.InvalidAggFuncError{}, protocol.AppErrorInvalid},
		{&timeseries.InvalidBatchPointError{}, protocol.AppErrorInvalid},
		{&timeseries.ClosedError{}, protocol.AppErrorUnavailable},
		{&protocol.KeyTooLongError{Length: 70000}, protocol.AppErrorInvalid},
		{&vlog.InvalidLogNameError{}, protocol.AppErrorInvalid},
		{&vlog.InvalidDescriptorError{}, protocol.AppErrorInvalid},
		{&vlog.LogNotFoundError{}, protocol.AppErrorInvalid},
		{&vlog.AppendBatchError{}, protocol.AppErrorInvalid},
		{&vlog.SizeOutOfRangeError{}, protocol.AppErrorInvalid},
		{&vlog.IndexOutOfRangeError{}, protocol.AppErrorInvalid},
		{&vlog.CheckpointRootMismatchError{}, protocol.AppErrorInvalid},
		{&vlog.EmptyCheckpointError{}, protocol.AppErrorInvalid},
		{&vlog.CosignatureError{}, protocol.AppErrorInvalid},
		{&vlog.CheckpointNotFoundError{}, protocol.AppErrorInvalid},
		{&vlog.CheckpointTextMismatchError{}, protocol.AppErrorInvalid},
		{&vlog.UnknownCosignerError{}, protocol.AppErrorInvalid},
		{&vlog.InvalidCosignedNoteError{}, protocol.AppErrorInvalid},
		{&vlog.ExpireNotAllowedError{}, protocol.AppErrorInvalid},
		{&vlog.LogExistsError{}, protocol.AppErrorConflict},
		{&vlog.CheckpointExistsError{}, protocol.AppErrorConflict},
		{&vlog.KeyVersionConflictError{}, protocol.AppErrorConflict},
		{errors.New("pebble: write failed"), protocol.AppErrorFault},
	} {
		if got := RefusalKind(fmt.Errorf("apply: %w", tc.err)); got != tc.want {
			t.Errorf("RefusalKind(%T) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

// TestRefusalResult_EncodesTheKindAndMessage: the payload a handler returns
// decodes to exactly the kind RefusalKind assigns and the error's own text.
func TestRefusalResult_EncodesTheKindAndMessage(t *testing.T) {
	err := &lease.InvalidTTLError{TTL: -1}
	msg, kind, ok := protocol.DecodeAppErrorKind(RefusalResult(err).Data)
	if !ok || kind != protocol.AppErrorInvalid || msg != err.Error() {
		t.Fatalf("decoded %q, %d, %v; want %q, AppErrorInvalid, true", msg, kind, ok, err.Error())
	}
	msg, kind, ok = protocol.DecodeAppErrorKind(CapabilityResult("lessor not configured").Data)
	if !ok || kind != protocol.AppErrorCapability || msg != "lessor not configured" {
		t.Fatalf("CapabilityResult decoded %q, %d, %v", msg, kind, ok)
	}
}
