//go:build qrdb_embedded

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

package main

import (
	"context"
	"errors"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestEmbeddedWatchConfig_NilIsTheZeroValue(t *testing.T) {
	if got := embeddedWatchConfig(nil); got != (qrdbconfig.WatchConfig{}) {
		t.Fatalf("embeddedWatchConfig(nil) = %+v, want the zero value", got)
	}
}

func TestEmbeddedWatchConfig_CarriesBothKeys(t *testing.T) {
	got := embeddedWatchConfig(&EmbeddedWatchConfig{BufferSize: 64, MaxWatchers: 3})
	if got.BufferSize != 64 || got.MaxWatchers != 3 {
		t.Fatalf("embeddedWatchConfig = %+v, want BufferSize 64, MaxWatchers 3", got)
	}
}

func TestStartEmbedded_WatchMaxWatchersRefusesTheWatchPastTheCap(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
	cfg := &EmbeddedConfig{
		StorageBackend: "memory",
		DataDir:        t.TempDir(),
		Watch:          &EmbeddedWatchConfig{MaxWatchers: 1},
	}
	if err := esb.StartEmbedded(cfg); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	defer func() { _ = esb.StopEmbedded() }()
	cl, err := conn.loadClient()
	if err != nil {
		t.Fatalf("loadClient: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := cl.Watch().WatchPrefix(ctx, "w/", transport.WatchOptions{}); err != nil {
		t.Fatalf("first watch: %v", err)
	}
	var le *transport.WatcherLimitError
	if _, err := cl.Watch().WatchPrefix(ctx, "w/", transport.WatchOptions{}); !errors.As(err, &le) {
		t.Fatalf("second watch at max_watchers 1: err = %v (%T), want *transport.WatcherLimitError", err, err)
	}
}
