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

package errclass

import (
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestRefusal_featureWithdraw pins that each feature-gate refusal carries its
// reason and the feature through a wrap, rebuilds from its metadata, and
// keeps its class (go-qrdb#2124).
func TestRefusal_featureWithdraw(t *testing.T) {
	const f = "example-feature"
	cases := []struct {
		err     error
		reason  string
		class   Class
		rebuild func(map[string]string) error
	}{
		{
			err:    &featuregate.WithdrawActivatedError{Feature: f},
			reason: featuregate.ReasonWithdrawActivated,
			class:  FailedPrecondition,
			rebuild: func(md map[string]string) error {
				return featuregate.WithdrawActivatedFromMetadata(md)
			},
		},
		{
			err:    &featuregate.UnknownFeatureError{Feature: f},
			reason: featuregate.ReasonUnknownFeature,
			class:  InvalidArgument,
			rebuild: func(md map[string]string) error {
				return featuregate.UnknownFeatureFromMetadata(md)
			},
		},
		{
			err:    &featuregate.UnsupportedFeatureError{Feature: f},
			reason: featuregate.ReasonUnsupportedFeature,
			class:  FailedPrecondition,
			rebuild: func(md map[string]string) error {
				return featuregate.UnsupportedFeatureFromMetadata(md)
			},
		},
	}
	for _, c := range cases {
		reason, md, ok := Refusal(&wrappedError{c.err})
		if !ok || reason != c.reason {
			t.Fatalf("Refusal(%T) = %q, %v; want %q, true", c.err, reason, ok, c.reason)
		}
		if got := c.rebuild(md); !reflect.DeepEqual(got, c.err) {
			t.Fatalf("Refusal(%T) metadata rebuilds %#v, want %#v", c.err, got, c.err)
		}
		if got := Classify(&wrappedError{c.err}); got != c.class {
			t.Fatalf("Classify(%T) = %v, want %v", c.err, got, c.class)
		}
	}
}

// TestClassify_featureWithdrawUnsupported pins that a host whose backend
// cannot withdraw a feature answers Unimplemented, not an internal error.
func TestClassify_featureWithdrawUnsupported(t *testing.T) {
	err := &service.FeatureWithdrawUnsupportedError{}
	if got := Classify(err); got != Unimplemented {
		t.Fatalf("Classify(%T) = %v, want Unimplemented", err, got)
	}
	if reason, md, ok := Refusal(err); ok || reason != "" || md != nil {
		t.Fatalf("Refusal(%T) = %q, %v, %v; want none", err, reason, md, ok)
	}
}
