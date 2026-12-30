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

package volume

import (
	"errors"
	"strings"
	"testing"
)

func TestErrors_MessagesNameTheSubject(t *testing.T) {
	cause := errors.New("boom")
	cases := []struct {
		name string
		err  error
		want []string
	}{
		{"ProviderAlreadyRegisteredError", &ProviderAlreadyRegisteredError{Provider: "dir"}, []string{"dir"}},
		{"ProviderNotRegisteredError", &ProviderNotRegisteredError{Provider: "luks2", Available: []string{"dir"}}, []string{"luks2", "dir"}},
		{"InvalidProviderError", &InvalidProviderError{Reason: "nil provider"}, []string{"nil provider"}},
		{"InvalidSpecError", &InvalidSpecError{Pool: "fast", Reason: "empty pool name"}, []string{"fast", "empty pool name"}},
		{"OpenError", &OpenError{Provider: "dir", Pool: "fast", Err: cause}, []string{"dir", "fast", "boom"}},
		{"UsageError", &UsageError{Pool: "fast", Err: cause}, []string{"fast", "boom"}},
		{"ClosedVolumeError", &ClosedVolumeError{Pool: "fast"}, []string{"fast"}},
		{"InvalidMasterKeyError", &InvalidMasterKeyError{}, []string{"master key"}},
		{"InvalidVolumeIdentityError", &InvalidVolumeIdentityError{NodeID: "node-1", Pool: "fast"}, []string{"node-1", "fast"}},
		{"VolumeKeyDerivationError", &VolumeKeyDerivationError{NodeID: "node-1", Pool: "fast", Err: cause}, []string{"node-1", "fast", "boom"}},
		{"notADirectoryError", &notADirectoryError{}, []string{"directory"}},
		{"OpenAtBootError", &OpenAtBootError{Failures: []OpenFailure{
			{Pool: "fast", Provider: "dir", Err: cause},
			{Pool: "vault", Provider: "luks2", Err: errors.New("device not present")},
		}}, []string{"fast", "dir", "boom", "vault", "luks2", "device not present", "allow-degraded-volume-boot"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			msg := c.err.Error()
			if msg == "" {
				t.Fatal("Error() returned an empty string")
			}
			for _, want := range c.want {
				if !strings.Contains(msg, want) {
					t.Fatalf("Error() = %q, want it to contain %q", msg, want)
				}
			}
		})
	}
}

func TestErrors_UnwrapReachesCause(t *testing.T) {
	cause := errors.New("boom")

	cases := []struct {
		name string
		err  error
	}{
		{"OpenError", &OpenError{Provider: "dir", Pool: "fast", Err: cause}},
		{"UsageError", &UsageError{Pool: "fast", Err: cause}},
		{"VolumeKeyDerivationError", &VolumeKeyDerivationError{NodeID: "node-1", Pool: "fast", Err: cause}},
		{"OpenAtBootError", &OpenAtBootError{Failures: []OpenFailure{{Pool: "fast", Provider: "dir", Err: cause}}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if !errors.Is(c.err, cause) {
				t.Fatalf("errors.Is(%v, cause) = false, want true", c.err)
			}
		})
	}
}

// TestOpenAtBootError_UnwrapListsEveryFailure proves Unwrap() []error
// carries every failure's cause, not just the first -- errors.Is must
// find a cause buried anywhere in Failures.
func TestOpenAtBootError_UnwrapListsEveryFailure(t *testing.T) {
	first := errors.New("first boom")
	second := errors.New("second boom")
	err := &OpenAtBootError{Failures: []OpenFailure{
		{Pool: "fast", Provider: "dir", Err: first},
		{Pool: "vault", Provider: "luks2", Err: second},
	}}
	if !errors.Is(err, first) {
		t.Error("errors.Is did not find the first failure's cause")
	}
	if !errors.Is(err, second) {
		t.Error("errors.Is did not find the second failure's cause")
	}
}
