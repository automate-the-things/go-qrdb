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

// Two seals that overlap each take the observers: the first to finish does
// not reopen observer registration while the other still runs them, since
// that seal would wipe the key without calling an observer registered now.
func TestOnSealingUnlessBegun_RefusedWhileAnOverlappingSealRuns(t *testing.T) {
	b := newUnsealedStorageBarrier(t)

	gates := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	entered := make(chan int, 2)
	var calls atomic.Int32
	b.OnSealing(func(context.Context) error {
		i := int(calls.Add(1)) - 1
		if i >= len(gates) {
			return nil
		}
		entered <- i
		<-gates[i]
		return nil
	})

	done := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	for i := range done {
		go func() {
			defer close(done[i])
			_ = b.Seal()
		}()
	}
	for range gates {
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("both seals did not take the observers")
		}
	}

	close(gates[0])
	select {
	case <-done[0]:
	case <-done[1]:
	case <-time.After(10 * time.Second):
		t.Fatal("the first seal did not finish")
	}
	if OnSealingUnlessBegun(b, func(context.Context) error { return nil }) {
		t.Fatal("observer registered while an overlapping seal still runs its observers")
	}

	close(gates[1])
	for i := range done {
		select {
		case <-done[i]:
		case <-time.After(10 * time.Second):
			t.Fatalf("seal %d did not finish", i)
		}
	}
	if !OnSealingUnlessBegun(b, func(context.Context) error { return nil }) {
		t.Fatal("observer refused after every seal finished")
	}
}
