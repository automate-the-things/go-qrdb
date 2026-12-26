// Copyright (c) 2026 Jeremy Hahn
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

package holderwire

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/ceremonyopts"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func requireWiped(t *testing.T, name string, b []byte) {
	t.Helper()
	for _, c := range b {
		if c != 0 {
			t.Errorf("%s not wiped (%d bytes)", name, len(b))
			return
		}
	}
}

// The barrier secret crosses as protected memory and the request's copy is
// wiped.
func TestCeremonyInit_SecretIsSealedAndTheRequestWiped(t *testing.T) {
	ctx := context.Background()
	req := &transport.CeremonyInitializeRequest{
		SOPin: transport.Secret("so-pin-1234"), UserPin: transport.Secret("user-pin-1234"),
		Secret: []byte("barrier-secret"),
	}
	opts, err := CeremonyInitFrom(ctx, req)
	if err != nil {
		t.Fatalf("CeremonyInitFrom: %v", err)
	}
	defer ceremonyopts.Release(opts)
	requireWiped(t, "SOPin", req.SOPin)
	requireWiped(t, "UserPin", req.UserPin)
	requireWiped(t, "Secret", req.Secret)
	if pintest.String(ctx, opts.SOPin) != "so-pin-1234" || pintest.String(ctx, opts.UserPin) != "user-pin-1234" {
		t.Errorf("PINs did not survive sealing")
	}
	var got string
	if opts.Secret == nil {
		t.Fatal("non-empty secret must cross as a Buffer")
	}
	if err := opts.Secret.WithBytes(func(b []byte) error { got = string(b); return nil }); err != nil || got != "barrier-secret" {
		t.Errorf("Secret = %q, %v", got, err)
	}
}

// A PIN that cannot be sealed fails the conversion and leaves no plaintext
// behind in the request, whichever PIN failed.
// SOPin, UserPin and Secret may alias one buffer. Sealing one must not zero
// another before it is read: every field crosses with its own bytes, and the
// shared buffer is still wiped.
func TestCeremonyInit_OverlappingFieldsEachCrossIntact(t *testing.T) {
	ctx := context.Background()
	shared := []byte("shared-pin-1234")
	req := &transport.CeremonyInitializeRequest{
		SOPin: transport.Secret(shared), UserPin: transport.Secret(shared), Secret: shared,
	}
	opts, err := CeremonyInitFrom(ctx, req)
	if err != nil {
		t.Fatalf("CeremonyInitFrom: %v", err)
	}
	defer ceremonyopts.Release(opts)
	if opts.SOPin == nil || opts.UserPin == nil || opts.Secret == nil {
		t.Fatalf("a field sharing its buffer was lost: SOPin=%t UserPin=%t Secret=%t",
			opts.SOPin != nil, opts.UserPin != nil, opts.Secret != nil)
	}
	if pintest.String(ctx, opts.SOPin) != "shared-pin-1234" {
		t.Error("SO PIN did not cross intact")
	}
	if pintest.String(ctx, opts.UserPin) != "shared-pin-1234" {
		t.Error("user PIN did not cross intact")
	}
	var same bool
	if err := opts.Secret.WithBytes(func(b []byte) error { same = string(b) == "shared-pin-1234"; return nil }); err != nil || !same {
		t.Errorf("Secret did not cross intact (err %v)", err)
	}
	requireWiped(t, "shared request buffer", shared)
}

func TestCeremonyInit_SealFailureWipesTheRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	soFails := &transport.CeremonyInitializeRequest{
		SOPin: transport.Secret("so-pin-1234"), UserPin: transport.Secret("user-pin-1234"),
		Secret: []byte("barrier-secret"),
	}
	if opts, err := CeremonyInitFrom(ctx, soFails); err == nil {
		ceremonyopts.Release(opts)
		t.Fatal("SO PIN seal on a cancelled context must fail")
	}
	requireWiped(t, "SOPin", soFails.SOPin)
	requireWiped(t, "UserPin", soFails.UserPin)
	requireWiped(t, "Secret", soFails.Secret)

	userFails := &transport.CeremonyInitializeRequest{
		UserPin: transport.Secret("user-pin-1234"),
		Secret:  []byte("barrier-secret"),
	}
	if opts, err := CeremonyInitFrom(ctx, userFails); err == nil {
		ceremonyopts.Release(opts)
		t.Fatal("user PIN seal on a cancelled context must fail")
	}
	requireWiped(t, "UserPin", userFails.UserPin)
	requireWiped(t, "Secret", userFails.Secret)
}
