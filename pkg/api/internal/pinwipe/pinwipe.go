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

// Package pinwipe is how a server handler destroys a PIN it decoded from a
// request: Wipe zeroes the bytes in place. When the call's context carries a
// Recorder, Wipe also keeps an alias to every buffer it was handed, so a test
// driving the real handler can check, after the call returns, that each PIN
// the handler decoded is all zero. A context without a Recorder records
// nothing, and parallel tests never see each other's buffers.
package pinwipe

import (
	"context"
	"sync"
)

type recorderKey struct{}

// Recorder keeps an alias to every PIN buffer wiped under its context.
type Recorder struct {
	mu   sync.Mutex
	pins [][]byte
}

// With returns ctx carrying r.
func With(ctx context.Context, r *Recorder) context.Context {
	return context.WithValue(ctx, recorderKey{}, r)
}

// Wipe zeroes pin in place and, when ctx carries a Recorder, records an
// alias to it. An empty pin is not recorded.
func Wipe(ctx context.Context, pin []byte) {
	clear(pin)
	if len(pin) == 0 {
		return
	}
	r, ok := ctx.Value(recorderKey{}).(*Recorder)
	if !ok || r == nil {
		return
	}
	r.mu.Lock()
	r.pins = append(r.pins, pin)
	r.mu.Unlock()
}

// Pins returns the aliases recorded so far.
func (r *Recorder) Pins() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]byte(nil), r.pins...)
}

// AllZero reports whether every recorded buffer is zero and returns how many
// buffers were recorded.
func (r *Recorder) AllZero() (int, bool) {
	pins := r.Pins()
	for _, p := range pins {
		for _, b := range p {
			if b != 0 {
				return len(pins), false
			}
		}
	}
	return len(pins), true
}
