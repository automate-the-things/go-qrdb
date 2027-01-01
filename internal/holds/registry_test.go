// Copyright 2026 Jeremy Hahn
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

package holds

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

func allowAnyone(context.Context, *auth.Identity) error { return nil }

func TestRegistry_RefusesUnregisteredKindAndSource(t *testing.T) {
	r := NewRegistry()
	require.NoError(t, r.RegisterKind("kind-a"))
	require.NoError(t, r.RegisterSource("source-a", allowAnyone))

	require.NoError(t, r.Check("kind-a", "source-a"))

	for _, tc := range []struct {
		name, kind, source string
		want               UnregisteredError
	}{
		{"kind", "kind-b", "source-a", UnregisteredError{RoleKind, "kind-b"}},
		{"source", "kind-a", "source-b", UnregisteredError{RoleSource, "source-b"}},
		{"both", "kind-b", "source-b", UnregisteredError{RoleKind, "kind-b"}},
		{"a source is no kind", "source-a", "source-a", UnregisteredError{RoleKind, "source-a"}},
		{"a kind is no source", "kind-a", "kind-a", UnregisteredError{RoleSource, "kind-a"}},
		{"empty", "", "", UnregisteredError{RoleKind, ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got *UnregisteredError
			require.ErrorAs(t, r.Check(tc.kind, tc.source), &got)
			assert.Equal(t, tc.want, *got)
			assert.Contains(t, got.Error(), fmt.Sprintf("%s %q", tc.want.Role, tc.want.Name))
		})
	}

	var got *UnregisteredError
	require.ErrorAs(t, r.MayAct(t.Context(), "source-b", &auth.Identity{Subject: "alice"}), &got)
	assert.Equal(t, UnregisteredError{RoleSource, "source-b"}, *got)
}

func TestRegistry_MayActAsksTheSourcesOwnRule(t *testing.T) {
	errNotYours := errors.New("not yours")
	only := func(subject string) ActRule {
		return func(_ context.Context, id *auth.Identity) error {
			if id.Subject != subject {
				return errNotYours
			}
			return nil
		}
	}
	r := NewRegistry()
	require.NoError(t, r.RegisterSource("source-a", only("alice")))
	require.NoError(t, r.RegisterSource("source-b", only("bob")))
	alice, bob := &auth.Identity{Subject: "alice"}, &auth.Identity{Subject: "bob"}

	require.NoError(t, r.MayAct(t.Context(), "source-a", alice))
	require.NoError(t, r.MayAct(t.Context(), "source-b", bob))

	for source, id := range map[string]*auth.Identity{"source-a": bob, "source-b": alice} {
		err := r.MayAct(t.Context(), source, id)
		var refused *NotSourceError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, source, refused.Source)
		require.ErrorIs(t, err, errNotYours, "the rule's reason is kept")
		assert.Contains(t, err.Error(), source)
	}

	t.Run("no identity is refused without asking", func(t *testing.T) {
		asked := false
		require.NoError(t, r.RegisterSource("source-c", func(context.Context, *auth.Identity) error {
			asked = true
			return nil
		}))
		var refused *NotSourceError
		require.ErrorAs(t, r.MayAct(t.Context(), "source-c", nil), &refused)
		assert.Equal(t, "source-c", refused.Source)
		assert.False(t, asked)
	})

	t.Run("a second registration does not replace the rule", func(t *testing.T) {
		var taken *AlreadyRegisteredError
		require.ErrorAs(t, r.RegisterSource("source-a", allowAnyone), &taken)
		assert.Equal(t, AlreadyRegisteredError{RoleSource, "source-a"}, *taken)
		assert.Contains(t, taken.Error(), "source-a")
		require.ErrorIs(t, r.MayAct(t.Context(), "source-a", bob), errNotYours)
	})

	t.Run("a source without a rule is refused", func(t *testing.T) {
		var missing *MissingRuleError
		require.ErrorAs(t, r.RegisterSource("source-d", nil), &missing)
		assert.Equal(t, "source-d", missing.Source)
		assert.Contains(t, missing.Error(), "source-d")
		var unregistered *UnregisteredError
		require.ErrorAs(t, r.MayAct(t.Context(), "source-d", alice), &unregistered)
	})
}

func TestRegistry_RegistersWhileRunning(t *testing.T) {
	const names = 32
	r := NewRegistry()
	require.NoError(t, r.RegisterKind("kind-first"))
	require.NoError(t, r.RegisterSource("source-first", allowAnyone))
	id := &auth.Identity{Subject: "alice"}

	var wg sync.WaitGroup
	for i := range names {
		kind, source := fmt.Sprintf("kind-%d", i), fmt.Sprintf("source-%d", i)
		wg.Go(func() {
			assert.NoError(t, r.RegisterKind(kind))
			assert.NoError(t, r.RegisterSource(source, allowAnyone))
			assert.NoError(t, r.Check(kind, source), "a name answers once registered")
		})
		wg.Go(func() {
			assert.NoError(t, r.Check("kind-first", "source-first"))
			assert.NoError(t, r.MayAct(t.Context(), "source-first", id))
		})
	}
	wg.Wait()

	for i := range names {
		assert.NoError(t, r.Check(fmt.Sprintf("kind-%d", i), fmt.Sprintf("source-%d", i)))
	}

	// A rule may use the registry it is asked through.
	require.NoError(t, r.RegisterSource("source-nested", func(context.Context, *auth.Identity) error {
		return r.RegisterKind("kind-nested")
	}))
	require.NoError(t, r.MayAct(t.Context(), "source-nested", id))
	require.NoError(t, r.Check("kind-nested", "source-nested"))
}

func TestRegistry_RefusesMalformedNames(t *testing.T) {
	for _, name := range []string{
		"", " ", "a b", "a/b", "a:b", "a\x00b", "a\n", "A", "aB", "é", "1a", "-a", ".a", "_a", "a-", "a.", "a_",
		strings.Repeat("a", maxRegisteredNameLen+1),
	} {
		t.Run(fmt.Sprintf("%q", name), func(t *testing.T) {
			r := NewRegistry()
			var malformed *MalformedNameError
			require.ErrorAs(t, r.RegisterKind(name), &malformed)
			assert.Equal(t, MalformedNameError{RoleKind, name}, *malformed)
			require.ErrorAs(t, r.RegisterSource(name, allowAnyone), &malformed)
			assert.Equal(t, MalformedNameError{RoleSource, name}, *malformed)
			assert.Contains(t, malformed.Error(), fmt.Sprintf("%q", name))

			var unregistered *UnregisteredError
			require.ErrorAs(t, r.Check(name, name), &unregistered, "a refused name is not registered")
		})
	}

	for _, name := range []string{"a", "a1", "layer.kind-of_target2", strings.Repeat("a", maxRegisteredNameLen)} {
		t.Run(name, func(t *testing.T) {
			r := NewRegistry()
			require.NoError(t, r.RegisterKind(name))
			require.NoError(t, r.RegisterSource(name, allowAnyone))
			require.NoError(t, r.Check(name, name))
			var taken *AlreadyRegisteredError
			require.ErrorAs(t, r.RegisterKind(name), &taken)
			assert.Equal(t, AlreadyRegisteredError{RoleKind, name}, *taken)
		})
	}
}
