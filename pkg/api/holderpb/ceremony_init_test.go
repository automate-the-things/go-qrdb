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

package holderpb

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/ceremonyopts"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
)

func requireWiped(t *testing.T, name string, b []byte) {
	t.Helper()
	for _, c := range b {
		if c != 0 {
			t.Errorf("%s not wiped: %q", name, b)
			return
		}
	}
}

// The barrier secret crosses as protected memory and the request's copy is
// wiped.
func TestCeremonyInit_SecretIsSealedAndTheRequestWiped(t *testing.T) {
	ctx := context.Background()
	req := &pb.CeremonyInitializeRequest{SoPin: "so-pin-1234", UserPin: "user-pin-1234", Secret: []byte("barrier-secret")}
	opts, err := CeremonyInitFromPB(ctx, req)
	if err != nil {
		t.Fatalf("CeremonyInitFromPB: %v", err)
	}
	defer ceremonyopts.Release(opts)
	requireWiped(t, "Secret", req.GetSecret())
	if pintest.String(ctx, opts.SOPin) != "so-pin-1234" || pintest.String(ctx, opts.UserPin) != "user-pin-1234" {
		t.Errorf("PINs did not survive sealing")
	}
	if opts.Secret == nil {
		t.Fatal("non-empty secret must cross as a Buffer")
	}
	var got string
	if err := opts.Secret.WithBytes(func(b []byte) error { got = string(b); return nil }); err != nil || got != "barrier-secret" {
		t.Errorf("Secret = %q, %v", got, err)
	}
}

// A PIN that cannot be sealed fails the conversion and wipes the request's
// secret, whichever PIN failed.
func TestCeremonyInit_SealFailureWipesTheSecret(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	soFails := &pb.CeremonyInitializeRequest{SoPin: "so-pin-1234", UserPin: "user-pin-1234", Secret: []byte("barrier-secret")}
	if opts, err := CeremonyInitFromPB(ctx, soFails); err == nil {
		ceremonyopts.Release(opts)
		t.Fatal("SO PIN seal on a cancelled context must fail")
	}
	requireWiped(t, "Secret", soFails.GetSecret())

	userFails := &pb.CeremonyInitializeRequest{UserPin: "user-pin-1234", Secret: []byte("barrier-secret")}
	if opts, err := CeremonyInitFromPB(ctx, userFails); err == nil {
		ceremonyopts.Release(opts)
		t.Fatal("user PIN seal on a cancelled context must fail")
	}
	requireWiped(t, "Secret", userFails.GetSecret())
}
