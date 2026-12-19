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

package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestPINReadResult_PrintsNoPINBytes pins that the struct carrying a read PIN
// in an unexported field prints no PIN bytes under %v, %+v, %#v or %s: fmt
// never reaches the field's own redaction, so the struct redacts it.
func TestPINReadResult_PrintsNoPINBytes(t *testing.T) {
	const pin = "482913"
	// The PIN as text, and as the decimal bytes %v prints for a []byte.
	leaks := []string{pin, "52 56 50 57 49 51"}
	r := pinReadResult{pin: transport.Secret(pin), err: errors.New("read failed")}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%x", "%q"} {
		for _, v := range []any{r, &r} {
			out := fmt.Sprintf(verb, v)
			for _, leak := range leaks {
				if strings.Contains(out, leak) {
					t.Fatalf("Sprintf(%s) of %T prints the PIN bytes", verb, v)
				}
			}
			if !strings.Contains(out, "read failed") {
				t.Fatalf("Sprintf(%s) of %T dropped the error", verb, v)
			}
		}
	}
}
