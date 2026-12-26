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

package embedded

import (
	"context"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
)

// TestPublicVerbsParity_Embedded fails when a publicverbs.Table row names an
// embedded method the Transport does not have, so the table cannot drift
// from the embedded surface it describes.
func TestPublicVerbsParity_Embedded(t *testing.T) {
	typ := reflect.TypeFor[*Transport]()
	for _, v := range publicverbs.Verbs {
		name := publicverbs.Table[v].Embedded
		if name == "" {
			t.Errorf("%s has no Embedded name in publicverbs.Table", v)
			continue
		}
		if _, ok := typ.MethodByName(name); !ok {
			t.Errorf("publicverbs.Table names embedded %s (%s), but *Transport has no such method", name, v)
		}
	}
}

// TestPublicVerbsParity_EmbeddedHealthNeedsNoIdentity pins that the
// embedded Health, the table's health row, is served to a context carrying
// no identity at all, as every network transport serves it to a caller with
// no certificate.
func TestPublicVerbsParity_EmbeddedHealthNeedsNoIdentity(t *testing.T) {
	if got := publicverbs.Table[publicverbs.VerbHealth].Embedded; got != "Health" {
		t.Fatalf("publicverbs.Table health Embedded = %q, want Health", got)
	}
	tr, err := New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	resp, err := tr.Health(context.Background())
	if err != nil {
		t.Fatalf("Health with no identity: %v", err)
	}
	if resp == nil {
		t.Fatal("Health with no identity returned a nil response")
	}
}
