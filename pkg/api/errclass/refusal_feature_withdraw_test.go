// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
