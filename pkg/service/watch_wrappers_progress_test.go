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

package service

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// silentWatcher answers no progress request: it is no ProgressRequester.
type silentWatcher struct{ watch.Watcher }

// answeringWatcher answers progress requests.
type answeringWatcher struct{ watch.Watcher }

func (answeringWatcher) RequestProgress() {}

// TestAdmittedWatcher_AnswersProgress proves the wrapper answers progress requests only when the watch it
// wraps does, though it is itself a ProgressRequester.
func TestAdmittedWatcher_AnswersProgress(t *testing.T) {
	if !watch.AnswersProgress(&admittedWatcher{inner: answeringWatcher{}}) {
		t.Error("wrapping an answering watch: AnswersProgress = false, want true")
	}
	if watch.AnswersProgress(&admittedWatcher{inner: silentWatcher{}}) {
		t.Error("wrapping a silent watch: AnswersProgress = true, want false")
	}
}

// TestHardConfinedFilteredWatcher_AnswersProgress proves the wrapper answers progress requests only when the watch it
// wraps does, though it is itself a ProgressRequester.
func TestHardConfinedFilteredWatcher_AnswersProgress(t *testing.T) {
	if !watch.AnswersProgress(&hardConfinedFilteredWatcher{inner: answeringWatcher{}}) {
		t.Error("wrapping an answering watch: AnswersProgress = false, want true")
	}
	if watch.AnswersProgress(&hardConfinedFilteredWatcher{inner: silentWatcher{}}) {
		t.Error("wrapping a silent watch: AnswersProgress = true, want false")
	}
}
