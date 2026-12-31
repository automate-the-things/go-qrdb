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
