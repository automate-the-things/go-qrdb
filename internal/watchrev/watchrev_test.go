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
