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

package watchrev

import (
	"errors"
	"strings"
	"testing"
)

// option stands in for watch.WatchOption, which watchrev cannot import.
type option interface{ apply() }

type streamOpt struct{}

func (streamOpt) apply() {}

// setStream sets Stream for one test and restores it after.
func setStream(t *testing.T, v any) {
	t.Helper()
	prev := Stream
	Stream = v
	t.Cleanup(func() { Stream = prev })
}

func TestStreamAsReturnsTheSetOption(t *testing.T) {
	setStream(t, streamOpt{})
	got, err := StreamAs[option]()
	if err != nil {
		t.Fatalf("StreamAs: %v", err)
	}
	if _, ok := got.(streamOpt); !ok {
		t.Fatalf("StreamAs returned %T, want streamOpt", got)
	}
}

func TestStreamAsUnsetIsErrStreamUnset(t *testing.T) {
	setStream(t, nil)
	got, err := StreamAs[option]()
	if !errors.Is(err, ErrStreamUnset) {
		t.Fatalf("StreamAs with Stream unset: err %v, want ErrStreamUnset", err)
	}
	if got != nil {
		t.Fatalf("StreamAs with Stream unset returned %v, want nil", got)
	}
}

func TestStreamAsWrongTypeIsErrStreamUnset(t *testing.T) {
	setStream(t, "not an option")
	_, err := StreamAs[option]()
	if !errors.Is(err, ErrStreamUnset) {
		t.Fatalf("StreamAs with a string Stream: err %v, want ErrStreamUnset", err)
	}
	if !strings.Contains(err.Error(), "have string") {
		t.Fatalf("StreamAs error %q does not name the type it found", err)
	}
}

func TestErrRecoveredIsDistinct(t *testing.T) {
	if errors.Is(ErrRecovered, ErrStreamUnset) || errors.Is(ErrStreamUnset, ErrRecovered) {
		t.Fatal("ErrRecovered and ErrStreamUnset must not match each other")
	}
}
