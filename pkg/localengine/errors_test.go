// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package localengine_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
)

// TestLocalStorageError_ErrorAndUnwrap covers each backend the message can
// name. The backend is interpolated, so a single case would not notice the
// field being dropped from the format.
func TestLocalStorageError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("permission denied")
	for _, backend := range []database.BackendType{
		database.BackendMemory, database.BackendFile, database.BackendPebble,
	} {
		t.Run(string(backend), func(t *testing.T) {
			err := &localengine.LocalStorageError{Backend: backend, Err: inner}
			want := "localengine: local " + string(backend) + " storage: permission denied"
			if got := err.Error(); got != want {
				t.Errorf("Error() = %q, want %q", got, want)
			}
			if !errors.Is(err, inner) {
				t.Error("errors.Is must reach the cause through Unwrap")
			}
		})
	}
}

// TestUnsupportedLocalBackendError_Error: the backend name is QUOTED, which is
// what makes an empty or whitespace value legible in an operator's log instead
// of vanishing into the sentence.
func TestUnsupportedLocalBackendError_Error(t *testing.T) {
	for _, tc := range []struct {
		backend database.BackendType
		want    string
	}{
		{database.BackendRaft, `localengine: unsupported local storage backend "raft"`},
		{"", `localengine: unsupported local storage backend ""`},
		{"not a backend", `localengine: unsupported local storage backend "not a backend"`},
	} {
		t.Run(string(tc.backend), func(t *testing.T) {
			err := &localengine.UnsupportedLocalBackendError{Backend: tc.backend}
			if got := err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLocalEngineError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("engine refused to open")
	err := &localengine.LocalEngineError{Err: inner}
	want := "localengine: local engine: engine refused to open"
	if got := err.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(err, inner) {
		t.Error("errors.Is must reach the cause through Unwrap")
	}
}

// TestFileLimitError_NamesBothNumbers: the refusal names the limit the
// process has and the count it needs, and the setting that drives it.
func TestFileLimitError_NamesBothNumbers(t *testing.T) {
	msg := (&localengine.FileLimitError{MaxOpen: 256, Required: 30720, Limit: 1024}).Error()
	for _, want := range []string{"1024", "30720", "storage.tenant_homes.max_open 256"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, want it to name %q", msg, want)
		}
	}
}
