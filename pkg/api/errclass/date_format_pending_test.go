// Copyright (c) 2025-2026 Jeremy Hahn
// Copyright (c) 2025-2026 Automate The Things, LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
