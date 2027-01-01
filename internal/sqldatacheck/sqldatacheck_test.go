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

package sqldatacheck

import (
	"errors"
	"testing"
)

// Of has no check to give until a source is registered, and then gives what
// that source answers for the key-value service it is asked about.
func TestOf(t *testing.T) {
	prev := source.Swap(nil)
	t.Cleanup(func() { source.Store(prev) })

	if Of("node") != nil {
		t.Fatal("Of with no source registered returned a check")
	}

	refused := errors.New("refused")
	Register(func(kv any) func() error {
		if kv != "node" {
			return nil
		}
		return func() error { return refused }
	})
	check := Of("node")
	if check == nil {
		t.Fatal("Of returned no check for the registered source's node")
	}
	if err := check(); !errors.Is(err, refused) {
		t.Fatalf("check() = %v, want the source's answer", err)
	}
	if Of("other") != nil {
		t.Fatal("Of returned a check for a service the source does not know")
	}
}
