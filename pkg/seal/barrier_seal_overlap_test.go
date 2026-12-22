// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

package seal

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// Overlapping seals join one transition: the observers run once, while
// the key is live, so what an observer saves under the key (a memory
// home's records) is never overwritten by a second run after the wipe; a
// joining seal returns only once the barrier is sealed; and an observer
// registered while the transition runs is refused (#2615 review 9).
func TestSeal_OverlappingSealsJoinOneTransition(t *testing.T) {
	b := newUnsealedStorageBarrier(t)

	gate := make(chan struct{})
	entered := make(chan struct{}, 2)
	var calls atomic.Int32
	var saved atomic.Pointer[[]byte]
	b.OnSealing(func(context.Context) error {
		calls.Add(1)
		entered <- struct{}{}
		<-gate
		// A memory home takes its records under the live key.
		sealed, err := b.Encrypt([]byte("record"))
		if err != nil {
			return err
		}
		saved.Store(&sealed)
		return nil
	})

	done := [2]chan error{make(chan error, 1), make(chan error, 1)}
	go func() { done[0] <- b.Seal() }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the seal did not take the observers")
	}
	go func() { done[1] <- b.Seal() }()
	select {
	case err := <-done[1]:
		t.Fatalf("an overlapping seal returned (%v) before the running seal sealed the barrier", err)
	case <-entered:
		t.Fatal("an overlapping seal ran the observers again")
	case <-time.After(100 * time.Millisecond):
	}
	if onSealingUnlessBegun(b, func(context.Context) error { return nil }) {
		t.Fatal("observer registered while a seal runs its observers")
	}

	close(gate)
	for i := range done {
		select {
		case err := <-done[i]:
			if err != nil {
				t.Fatalf("seal %d: %v", i, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("seal %d did not finish", i)
		}
	}
	if !b.IsSealed() {
		t.Fatal("the barrier is not sealed after both seals returned")
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("observers ran %d times for overlapping seals; want 1", n)
	}
	if !onSealingUnlessBegun(b, func(context.Context) error { return nil }) {
		t.Fatal("observer refused after the seal finished")
	}

	ctx := context.Background()
	if err := b.Unseal(ctx, MustCredentials(ctx, []byte("pw"))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	p := saved.Load()
	if p == nil {
		t.Fatal("the observer saved no records")
	}
	plain, err := b.Decrypt(*p)
	if err != nil || string(plain) != "record" {
		t.Fatalf("records after the overlapping seals = %q, %v; want \"record\"", plain, err)
	}
}
