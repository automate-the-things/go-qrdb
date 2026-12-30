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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// causeOnlyError has the shape of the SQL engine's error kinds: it exposes
// what it wraps through Cause() and not through Unwrap.
type causeOnlyError struct{ cause error }

func (e *causeOnlyError) Error() string { return e.cause.Error() }

func (e *causeOnlyError) Cause() error { return e.cause }

// TestClassify_DateFormatPending covers the CREATE TABLE refusal as it reaches
// a transport: inside SQLExecutionError, behind the engine's own wrapper.
func TestClassify_DateFormatPending(t *testing.T) {
	pending := &feature.NotActiveError{Feature: featuregate.SQLDateMicroseconds}
	if got := Classify(&service.SQLExecutionError{Err: &causeOnlyError{cause: pending}}); got != Unavailable {
		t.Errorf("pending date format: Classify = %v, want Unavailable", got)
	}
	if got := Classify(&service.SQLExecutionError{Err: &causeOnlyError{cause: errors.New("disk full")}}); got == Unavailable {
		t.Error("an unrelated statement failure was classified as a pending date format")
	}
}
