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

package ceremonyopts

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// sealedOptions builds options carrying a live SOPin, UserPin and Secret, the
// shape a transport decode point hands to CeremonyInitialize.
func sealedOptions(t *testing.T) *service.CeremonyInitializeOptions {
	t.Helper()
	ctx := context.Background()
	so, err := secure.NewSecret(ctx, []byte("so-pin-1234"))
	if err != nil {
		t.Fatalf("NewSecret(SOPin): %v", err)
	}
	user, err := secure.NewSecret(ctx, []byte("user-pin-1234"))
	if err != nil {
		so.Destroy()
		t.Fatalf("NewSecret(UserPin): %v", err)
	}
	buf, err := secure.NewBufferFromBytes([]byte("barrier-secret"))
	if err != nil {
		so.Destroy()
		user.Destroy()
		t.Fatalf("NewBufferFromBytes(Secret): %v", err)
	}
	return &service.CeremonyInitializeOptions{SOPin: so, UserPin: user, Secret: buf}
}

func TestRelease_NilOptions(t *testing.T) {
	Release(nil)
}

func TestRelease_ZeroValueOptions(t *testing.T) {
	Release(&service.CeremonyInitializeOptions{})
}

func TestRelease_DestroysEverySealedField(t *testing.T) {
	opts := sealedOptions(t)
	if !opts.SOPin.IsAlive() || !opts.UserPin.IsAlive() || !opts.Secret.IsAlive() {
		t.Fatal("fixture fields must be alive before Release")
	}
	Release(opts)
	if opts.SOPin.IsAlive() {
		t.Error("SOPin still alive after Release")
	}
	if opts.UserPin.IsAlive() {
		t.Error("UserPin still alive after Release")
	}
	if opts.Secret.IsAlive() {
		t.Error("Secret still alive after Release")
	}
	if err := opts.SOPin.WithBytes(context.Background(), func([]byte) error { return nil }); err == nil {
		t.Error("SOPin still opens after Release")
	}
	if err := opts.Secret.WithBytes(func([]byte) error { return nil }); err == nil {
		t.Error("Secret still readable after Release")
	}
}

func TestRelease_SecondCallIsNoOp(t *testing.T) {
	opts := sealedOptions(t)
	Release(opts)
	Release(opts)
	if opts.SOPin.IsAlive() || opts.UserPin.IsAlive() || opts.Secret.IsAlive() {
		t.Error("a field came back alive after a second Release")
	}
}
