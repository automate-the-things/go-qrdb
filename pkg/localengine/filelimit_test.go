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
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
)

// TestFileLimit_RefusesBelowBudget lowers this process's soft RLIMIT_NOFILE
// to a value between the node reserve and a 256-home budget and checks the
// boot check against the real limit: 256 homes are refused with both numbers
// named, no homes pass. The original limit is restored after.
func TestFileLimit_RefusesBelowBudget(t *testing.T) {
	var orig syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &orig); err != nil {
		t.Fatalf("Getrlimit: %v", err)
	}
	const lowered = localengine.NodeFileReserve + 2*localengine.HomeFileBudget
	if orig.Max < lowered {
		t.Fatalf("hard RLIMIT_NOFILE %d is below %d; the test needs room to set the soft limit", orig.Max, lowered)
	}
	t.Cleanup(func() {
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &orig); err != nil {
			t.Errorf("restore RLIMIT_NOFILE: %v", err)
		}
	})
	low := syscall.Rlimit{Cur: lowered, Max: orig.Max}
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &low); err != nil {
		t.Fatalf("Setrlimit: %v", err)
	}

	err := localengine.CheckFileLimit(256)
	var fl *localengine.FileLimitError
	if !errors.As(err, &fl) {
		t.Fatalf("CheckFileLimit(256) with limit %d = %v (%T), want *FileLimitError", lowered, err, err)
	}
	if fl.Limit != lowered || fl.Required != 256*localengine.HomeFileBudget+localengine.NodeFileReserve || fl.MaxOpen != 256 {
		t.Fatalf("FileLimitError = %+v, want Limit %d Required %d MaxOpen 256", fl, lowered, 256*localengine.HomeFileBudget+localengine.NodeFileReserve)
	}

	if err := localengine.CheckFileLimit(2); err != nil {
		t.Fatalf("CheckFileLimit(2) with limit %d = %v, want nil (2 homes fit)", lowered, err)
	}
	if err := localengine.CheckFileLimit(3); err == nil {
		t.Fatalf("CheckFileLimit(3) with limit %d = nil, want a refusal (3 homes do not fit)", lowered)
	}
}
