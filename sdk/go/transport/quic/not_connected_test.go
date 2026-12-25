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

package quic

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestNotConnected_CallAndWatchRefused pins that a transport that was never
// connected refuses a call and a watch with a ConnectionError naming its
// address, and does not panic.
func TestNotConnected_CallAndWatchRefused(t *testing.T) {
	const addr = "localhost:63002"
	ctx := context.Background()
	for name, call := range map[string]func(*Transport) error{
		"Put": func(tr *Transport) error { return tr.Put(ctx, "k", []byte("v")) },
		"Watch": func(tr *Transport) error {
			_, err := tr.Watch(ctx, "k", transport.WatchOptions{})
			return err
		},
		"WatchPrefix": func(tr *Transport) error {
			_, err := tr.WatchPrefix(ctx, "k", transport.WatchOptions{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v", r)
				}
			}()
			tr, err := New(transport.WithAddress(addr))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			err = call(tr)
			var ce *transport.ConnectionError
			if !errors.As(err, &ce) || ce.Address != addr || ce.Error() == "" {
				t.Fatalf("error = %T %v, want *transport.ConnectionError for %s", err, err, addr)
			}
		})
	}
}
