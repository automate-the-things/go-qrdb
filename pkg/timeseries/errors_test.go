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

package timeseries

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// ClosedError
// ---------------------------------------------------------------------------

func TestClosedError_Error_ContainsMessage(t *testing.T) {
	e := &ClosedError{}
	got := e.Error()
	if !strings.Contains(got, "storage is closed") {
		t.Errorf("Error: expected 'storage is closed', got %q", got)
	}
}

func TestClosedError_Error_HasPrefix(t *testing.T) {
	e := &ClosedError{}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// NilDBError
// ---------------------------------------------------------------------------

func TestNilDBError_Error_ContainsMessage(t *testing.T) {
	e := &NilDBError{}
	got := e.Error()
	if !strings.Contains(got, "storage is nil") {
		t.Errorf("Error: expected nil storage message, got %q", got)
	}
}

func TestNilDBError_Error_HasPrefix(t *testing.T) {
	e := &NilDBError{}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// InvalidMetricError
// ---------------------------------------------------------------------------

func TestInvalidMetricError_Error_ContainsMessage(t *testing.T) {
	e := &InvalidMetricError{}
	got := e.Error()
	if !strings.Contains(got, "metric name must not be empty") {
		t.Errorf("Error: expected metric message, got %q", got)
	}
}

func TestInvalidMetricError_Error_HasPrefix(t *testing.T) {
	e := &InvalidMetricError{}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

func TestNilRetentionPolicyError_Error_HasPrefix(t *testing.T) {
	e := &NilRetentionPolicyError{}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// InvalidTimestampError
// ---------------------------------------------------------------------------

func TestInvalidTimestampError_Error_ContainsMessage(t *testing.T) {
	e := &InvalidTimestampError{}
	got := e.Error()
	if !strings.Contains(got, "timestamp must not be zero") {
		t.Errorf("Error: expected timestamp message, got %q", got)
	}
}

func TestInvalidTimestampError_Error_HasPrefix(t *testing.T) {
	e := &InvalidTimestampError{}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// InvalidTimeRangeError
// ---------------------------------------------------------------------------

func TestInvalidTimeRangeError_Error_ContainsTimes(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	e := &InvalidTimeRangeError{Start: start, End: end}
	got := e.Error()
	if !strings.Contains(got, "2026") {
		t.Errorf("Error: expected start year in message, got %q", got)
	}
	if !strings.Contains(got, "2025") {
		t.Errorf("Error: expected end year in message, got %q", got)
	}
	if !strings.Contains(got, "before") {
		t.Errorf("Error: expected 'before' in message, got %q", got)
	}
}

func TestInvalidTimeRangeError_Error_HasPrefix(t *testing.T) {
	e := &InvalidTimeRangeError{
		Start: time.Now(),
		End:   time.Now().Add(-time.Hour),
	}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// DecodeError
// ---------------------------------------------------------------------------

func TestDecodeError_Error_ContainsReason(t *testing.T) {
	e := &DecodeError{Reason: "data too short"}
	got := e.Error()
	if !strings.Contains(got, "data too short") {
		t.Errorf("Error: expected reason, got %q", got)
	}
	if !strings.Contains(got, "decode failed") {
		t.Errorf("Error: expected 'decode failed', got %q", got)
	}
}

func TestDecodeError_Error_EmptyReason(t *testing.T) {
	e := &DecodeError{Reason: ""}
	got := e.Error()
	if !strings.Contains(got, "timeseries: decode failed:") {
		t.Errorf("Error: expected prefix for empty reason, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// WriteError
// ---------------------------------------------------------------------------

func TestWriteError_Error_ContainsInnerErr(t *testing.T) {
	inner := errors.New("disk full")
	e := &WriteError{Err: inner}
	got := e.Error()
	if !strings.Contains(got, "disk full") {
		t.Errorf("Error: expected inner error, got %q", got)
	}
	if !strings.Contains(got, "write failed") {
		t.Errorf("Error: expected 'write failed', got %q", got)
	}
}

func TestWriteError_Unwrap_ReturnsInnerError(t *testing.T) {
	inner := io.ErrUnexpectedEOF
	e := &WriteError{Err: inner}
	if !errors.Is(e, io.ErrUnexpectedEOF) {
		t.Error("Unwrap: errors.Is failed for inner error")
	}
}

func TestWriteError_Unwrap_MatchesAs(t *testing.T) {
	inner := errors.New("batch commit")
	e := &WriteError{Err: inner}
	var target *WriteError
	if !errors.As(e, &target) {
		t.Error("Unwrap: errors.As failed for WriteError")
	}
}

// ---------------------------------------------------------------------------
// ReadError
// ---------------------------------------------------------------------------

func TestReadError_Error_ContainsInnerErr(t *testing.T) {
	inner := errors.New("iterator failed")
	e := &ReadError{Err: inner}
	got := e.Error()
	if !strings.Contains(got, "iterator failed") {
		t.Errorf("Error: expected inner error, got %q", got)
	}
	if !strings.Contains(got, "read failed") {
		t.Errorf("Error: expected 'read failed', got %q", got)
	}
}

func TestReadError_Unwrap_ReturnsInnerError(t *testing.T) {
	inner := io.EOF
	e := &ReadError{Err: inner}
	if !errors.Is(e, io.EOF) {
		t.Error("Unwrap: errors.Is failed for inner error")
	}
}

func TestReadError_Unwrap_MatchesAs(t *testing.T) {
	inner := errors.New("seek failed")
	e := &ReadError{Err: inner}
	var target *ReadError
	if !errors.As(e, &target) {
		t.Error("Unwrap: errors.As failed for ReadError")
	}
}

// ---------------------------------------------------------------------------
// EmptyDirError
// ---------------------------------------------------------------------------

func TestEmptyDirError_Error_ContainsMessage(t *testing.T) {
	e := &EmptyDirError{}
	got := e.Error()
	if !strings.Contains(got, "data directory is empty") {
		t.Errorf("Error: expected 'data directory is empty', got %q", got)
	}
}

func TestEmptyDirError_Error_HasPrefix(t *testing.T) {
	e := &EmptyDirError{}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

// ---------------------------------------------------------------------------
// OpenDirError
// ---------------------------------------------------------------------------

func TestOpenDirError_Error_ContainsDirAndInnerErr(t *testing.T) {
	inner := errors.New("permission denied")
	e := &OpenDirError{Dir: "/tmp/bad-dir", Err: inner}
	got := e.Error()
	if !strings.Contains(got, "/tmp/bad-dir") {
		t.Errorf("Error: expected directory path, got %q", got)
	}
	if !strings.Contains(got, "permission denied") {
		t.Errorf("Error: expected inner error, got %q", got)
	}
	if !strings.Contains(got, "failed to open directory") {
		t.Errorf("Error: expected 'failed to open directory', got %q", got)
	}
}

func TestOpenDirError_Error_HasPrefix(t *testing.T) {
	e := &OpenDirError{Dir: "/data", Err: errors.New("err")}
	got := e.Error()
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

func TestOpenDirError_Unwrap_ReturnsInnerError(t *testing.T) {
	inner := io.ErrClosedPipe
	e := &OpenDirError{Dir: "/data", Err: inner}
	if !errors.Is(e, io.ErrClosedPipe) {
		t.Error("Unwrap: errors.Is failed for inner error")
	}
}

func TestOpenDirError_Unwrap_MatchesAs(t *testing.T) {
	inner := errors.New("lock held")
	e := &OpenDirError{Dir: "/data", Err: inner}
	var target *OpenDirError
	if !errors.As(e, &target) {
		t.Error("Unwrap: errors.As failed for OpenDirError")
	}
	if target.Dir != "/data" {
		t.Errorf("As: Dir = %q, want %q", target.Dir, "/data")
	}
}

func TestValidationError_Error_ContainsOpAndMessage(t *testing.T) {
	e := &ValidationError{Op: "QueryRequest.Validate", Message: "percentile must be between 0 and 100"}
	got := e.Error()
	if !strings.Contains(got, "QueryRequest.Validate") {
		t.Errorf("Error: expected op in message, got %q", got)
	}
	if !strings.Contains(got, "percentile must be between 0 and 100") {
		t.Errorf("Error: expected message in output, got %q", got)
	}
	if !strings.HasPrefix(got, "timeseries:") {
		t.Errorf("Error: expected 'timeseries:' prefix, got %q", got)
	}
}

func TestInvalidAggFuncError_Error_ContainsFuncID(t *testing.T) {
	e := &InvalidAggFuncError{Func: AggFunc(99)}
	got := e.Error()
	if !strings.Contains(got, "99") {
		t.Errorf("Error: expected func id '99' in message, got %q", got)
	}
	if !strings.Contains(got, "invalid aggregation function") {
		t.Errorf("Error: expected 'invalid aggregation function', got %q", got)
	}
}

func TestInvalidBatchPointError_Error_ContainsIndex(t *testing.T) {
	inner := &InvalidMetricError{}
	e := &InvalidBatchPointError{Index: 3, Err: inner}
	got := e.Error()
	if !strings.Contains(got, "3") {
		t.Errorf("Error: expected index '3' in message, got %q", got)
	}
	if !strings.Contains(got, "invalid data point at index") {
		t.Errorf("Error: expected 'invalid data point at index', got %q", got)
	}
}

func TestInvalidBatchPointError_Unwrap_ReturnsInnerError(t *testing.T) {
	inner := &InvalidTimestampError{}
	e := &InvalidBatchPointError{Index: 0, Err: inner}
	var ite *InvalidTimestampError
	if !errors.As(e, &ite) {
		t.Error("Unwrap: errors.As failed for inner InvalidTimestampError")
	}
}
