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

package mcptool

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

func TestFromContext_ReturnsStoredTool(t *testing.T) {
	tests := []struct {
		name string
		tool Tool
	}{
		{"module method", Tool{Method: "/example.v1.Notes/Create"}},
		{"public tool", Tool{PublicPolicy: permission.AdminHealth}},
		{"both fields", Tool{Method: "/example.v1.Notes/Get", PublicPolicy: permission.AdminHealth}},
		{"zero tool", Tool{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FromContext(NewContext(context.Background(), tt.tool)); got != tt.tool {
				t.Errorf("FromContext() = %+v, want %+v", got, tt.tool)
			}
		})
	}
}

func TestFromContext_WithoutToolReturnsZero(t *testing.T) {
	if got := FromContext(context.Background()); got != (Tool{}) {
		t.Errorf("FromContext() = %+v, want the zero Tool", got)
	}
}

func TestNewContext_InnerReplacesOuterAndLeavesParent(t *testing.T) {
	outer := Tool{Method: "/example.v1.Notes/Create", PublicPolicy: permission.AdminHealth}
	// The inner tool sets one field only: the outer's policy must not show
	// through it.
	inner := Tool{Method: "/example.v1.Notes/Delete"}

	root := context.Background()
	parent := NewContext(root, outer)
	child := NewContext(parent, inner)

	if got := FromContext(child); got != inner {
		t.Errorf("child: FromContext() = %+v, want %+v", got, inner)
	}
	if got := FromContext(parent); got != outer {
		t.Errorf("parent: FromContext() = %+v, want %+v", got, outer)
	}
	if got := FromContext(root); got != (Tool{}) {
		t.Errorf("root: FromContext() = %+v, want the zero Tool", got)
	}
}

func TestNewContext_KeepsParentValuesAndCancellation(t *testing.T) {
	type otherKey struct{}
	parent, cancel := context.WithCancel(context.WithValue(context.Background(), otherKey{}, "kept"))
	defer cancel()

	ctx := NewContext(parent, Tool{Method: "/example.v1.Notes/Get"})
	if got := ctx.Value(otherKey{}); got != "kept" {
		t.Errorf("parent value = %v, want %q", got, "kept")
	}

	cancel()
	if ctx.Err() != context.Canceled {
		t.Errorf("Err() = %v, want %v", ctx.Err(), context.Canceled)
	}
}
