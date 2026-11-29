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

package pinwipe

import (
	"context"
	"testing"
)

func TestWipe(t *testing.T) {
	t.Run("no recorder wipes", func(t *testing.T) {
		pin := []byte("1234")
		Wipe(context.Background(), pin)
		if string(pin) != "\x00\x00\x00\x00" {
			t.Fatalf("pin not wiped: %q", pin)
		}
	})
	t.Run("empty pin", func(t *testing.T) {
		r := &Recorder{}
		Wipe(With(context.Background(), r), nil)
		if n, _ := r.AllZero(); n != 0 {
			t.Fatalf("empty pin recorded: %d", n)
		}
	})
	t.Run("recorder sees alias", func(t *testing.T) {
		r := &Recorder{}
		ctx := With(context.Background(), r)
		a, b := []byte("1234"), []byte("5678")
		Wipe(ctx, a)
		Wipe(ctx, b)
		n, zero := r.AllZero()
		if n != 2 || !zero {
			t.Fatalf("AllZero = %d, %v; want 2, true", n, zero)
		}
		a[0] = 1 // the recorder holds aliases, not copies
		if _, zero := r.AllZero(); zero {
			t.Fatal("recorder holds copies, not aliases")
		}
	})
}
