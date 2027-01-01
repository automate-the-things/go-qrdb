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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestDatabaseBinding_UpdateCompaction_Success(t *testing.T) {
	conn := newDatabaseTestConn(t, &bindingDatabaseService{})
	b := NewDatabaseBinding(testLogger(t), conn)

	info, err := b.UpdateCompaction("events", &transport.UpdateDatabaseCompactionRequest{
		Compaction: &transport.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 5},
	})
	if err != nil {
		t.Fatalf("UpdateCompaction: %v", err)
	}
	if info.Name != "events" || info.Compaction == nil || info.Compaction.RetainRevisions != 5 {
		t.Fatalf("info = %+v", info)
	}
}

func TestDatabaseBinding_UpdateCompaction_NotConnected(t *testing.T) {
	b := NewDatabaseBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	var nce *NotConnectedError
	if _, err := b.UpdateCompaction("events", &transport.UpdateDatabaseCompactionRequest{}); !errors.As(err, &nce) {
		t.Fatalf("not connected = %v", err)
	}
}
