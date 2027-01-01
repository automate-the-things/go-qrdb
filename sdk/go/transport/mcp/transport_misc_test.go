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

package mcp

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// transport_watch.go - WatchPrefix on closed transport
// ---------------------------------------------------------------------------

func TestWatchPrefix_Closed(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if _, err := tr.WatchPrefix(context.Background(), "p", transport.WatchOptions{}); !errors.As(err, &ce) {
		t.Errorf("WatchPrefix: %v", err)
	}
}

func TestWatch_Closed(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError

	if _, err := tr.Watch(context.Background(), "k", transport.WatchOptions{}); !errors.As(err, &ce) {
		t.Errorf("Watch: %v", err)
	}
}

// ---------------------------------------------------------------------------
// isWatchCanceledError
// ---------------------------------------------------------------------------

func TestIsWatchCanceledError(t *testing.T) {
	if isWatchCanceledError(nil) {
		t.Error("nil should return false")
	}
	if !isWatchCanceledError(errors.New("watch canceled by server")) {
		t.Error("'canceled' message should return true")
	}
	if isWatchCanceledError(errors.New("other error")) {
		t.Error("non-cancel error should return false")
	}
}
