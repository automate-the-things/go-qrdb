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

package errclass_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestWire_KeyWrapFailedEndsTheChain: a key-wrap provider's error below a
// *dek.KeyWrapFailedError gives no field a transport builds -- class,
// message, refusal reason and metadata, retry delay -- even when it is a
// typed error a refusal encoder would carry, while errors.Is and errors.As
// still reach it in process.
func TestWire_KeyWrapFailedEndsTheChain(t *testing.T) {
	const providerText = "provider-detail"
	causes := map[string]error{
		"command conflict": &service.CommandConflictError{Message: "rejected input " + providerText},
		"write guard":      fmt.Errorf("%w: rejected input %s", &service.WriteGuardRefusedError{}, providerText),
		"key outage":       &seal.BarrierKeyUnavailableError{Barrier: providerText, Err: errors.New(providerText)},
	}
	for name, cause := range causes {
		leaf := &dek.KeyWrapFailedError{TenantID: "acme", Version: 1, Err: cause}
		for form, err := range map[string]error{
			"bare":    leaf,
			"wrapped": fmt.Errorf("service: rewrap: %w", leaf),
			"joined":  errors.Join(errors.New("context"), fmt.Errorf("rewrap: %w", leaf)),
		} {
			t.Run(name+"/"+form, func(t *testing.T) {
				if got := errclass.Classify(err); got != errclass.InvalidArgument {
					t.Errorf("Classify = %v, want InvalidArgument, the key-wrap failure's own class", got)
				}
				if msg := errclass.Message(err); strings.Contains(msg, providerText) {
					t.Errorf("Message = %q carries the provider's error", msg)
				}
				if reason, md, ok := errclass.Refusal(err); ok {
					t.Errorf("Refusal = %q %v, want none: a key-wrap failure carries no refusal of its cause", reason, md)
				}
				if d, ok := errclass.RetryAfter(err); ok {
					t.Errorf("RetryAfter = %v, want none", d)
				}
				if !errors.Is(err, dek.ErrKeyWrapFailed) || !errors.Is(err, cause) {
					t.Error("in process the error no longer answers for the key-wrap failure and its cause")
				}
			})
		}
	}
}
