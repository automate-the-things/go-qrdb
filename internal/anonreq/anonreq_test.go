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

package anonreq_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/anonreq"
	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
)

// TestIs pins that only a marked context, or one derived from it, is anonymous.
func TestIs(t *testing.T) {
	ctx := context.Background()
	if anonreq.Is(ctx) {
		t.Fatal("a plain context must not be marked anonymous")
	}
	marked := anonreq.Mark(ctx)
	if !anonreq.Is(marked) {
		t.Fatal("Mark did not mark the context")
	}
	if anonreq.Is(ctx) {
		t.Fatal("Mark changed the parent context")
	}
	child, cancel := context.WithCancel(marked)
	defer cancel()
	if !anonreq.Is(child) {
		t.Fatal("the mark must survive a derived context")
	}
}

// TestSealedWindowSharesTheMark pins that the listeners, which mark a request
// through sealedwindow, and the services, which read it here, use one mark. Two
// marks would make a service take an anonymous request for an authenticated one.
func TestSealedWindowSharesTheMark(t *testing.T) {
	if !anonreq.Is(sealedwindow.WithAnonymous(context.Background())) {
		t.Error("anonreq.Is does not read the mark sealedwindow.WithAnonymous sets")
	}
	if !sealedwindow.Anonymous(anonreq.Mark(context.Background())) {
		t.Error("sealedwindow.Anonymous does not read the mark anonreq.Mark sets")
	}
}
