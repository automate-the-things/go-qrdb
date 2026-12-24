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

package transport

import (
	"errors"
	"fmt"
	"testing"
)

func TestIsBarrierSealed_MatchesThroughWrapping(t *testing.T) {
	sealed := &BarrierSealedError{Message: "barrier sealed"}
	if !IsBarrierSealed(sealed) {
		t.Fatal("bare sealed error not matched")
	}
	if !IsBarrierSealed(fmt.Errorf("probe: %w", sealed)) {
		t.Fatal("wrapped sealed error not matched")
	}
	if got, want := sealed.Error(), "transport: barrier sealed: barrier sealed"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestIsBarrierSealed_RejectsOtherErrors(t *testing.T) {
	for name, err := range map[string]error{
		"nil":     nil,
		"other":   errors.New("unavailable"),
		"request": &RequestError{Method: "Get", Err: errors.New("unavailable")},
	} {
		if IsBarrierSealed(err) {
			t.Errorf("%s: matched as sealed", name)
		}
	}
}
