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

package embedded

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The embedded refusal matches transport.IsBarrierSealed like every network
// transport's, and still matches seal.ErrSealed.
func TestBarrierSealedError_MatchesTheTransportSealedError(t *testing.T) {
	for name, err := range map[string]error{
		"bare":    &BarrierSealedError{Err: seal.ErrSealed},
		"wrapped": fmt.Errorf("call: %w", &BarrierSealedError{}),
	} {
		if !transport.IsBarrierSealed(err) {
			t.Errorf("%s: transport.IsBarrierSealed = false", name)
		}
		if !errors.Is(err, seal.ErrSealed) {
			t.Errorf("%s: errors.Is(seal.ErrSealed) = false", name)
		}
		var sealed *transport.BarrierSealedError
		if errors.As(err, &sealed) && sealed.Message == "" {
			t.Errorf("%s: transport error carries no message", name)
		}
	}
}

func TestBarrierSealedError_AsRefusesOtherTargets(t *testing.T) {
	var reqErr *transport.RequestError
	if errors.As(&BarrierSealedError{}, &reqErr) {
		t.Fatal("matched an unrelated target")
	}
}

// A BarrierSealedError names and unwraps the cause it carries, and still
// reads as a message when it carries none.
func TestBarrierSealedError_CarriesItsCause(t *testing.T) {
	if (&BarrierSealedError{}).Error() == "" {
		t.Fatal("Error() is empty without a cause")
	}
	inner := errors.New("inner")
	e := &BarrierSealedError{Err: inner}
	if !strings.Contains(e.Error(), "inner") {
		t.Fatalf("Error() = %q, want it to name the cause", e.Error())
	}
	if !errors.Is(e, inner) {
		t.Fatal("errors.Is(e, cause) = false")
	}
}
