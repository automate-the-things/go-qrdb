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

//go:build !qrdb_upgrade_probe

package store

import (
	"context"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestUpgradeProbe_RefusedWithoutTag proves a binary without the
// qrdb_upgrade_probe tag (the matrix's "N") refuses upgradeProbeOpByte
// as an unknown opcode -- an absent capability, encoded into the result so
// consensus does not stall -- and stores nothing: the reason the command may
// be proposed only once every member supports featuregate.UpgradeProbe.
// upgradeProbeOpByte is the byte the qrdb_upgrade_probe build names
// protocol.OpUpgradeProbe; an untagged build has no such constant.
const upgradeProbeOpByte byte = 0xF0

func TestUpgradeProbe_RefusedWithoutTag(t *testing.T) {
	s := openExtendedStore(t)

	cmd := mustEncode(protocol.EncodeMVCCPut([]byte("upgrade-probe/k"), []byte("v"), 0))
	cmd[0] = upgradeProbeOpByte
	results := make([]sm.Result, 1)
	if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: cmd}}, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	msg, ok := protocol.DecodeAppError(results[0].Data)
	want := (&protocol.UnknownOpError{Op: upgradeProbeOpByte}).Error()
	if !ok || msg != want {
		t.Fatalf("result = %q (app error %v), want %q", msg, ok, want)
	}
	if _, lookupErr := s.Lookup(context.Background(), []byte("upgrade-probe/k")); lookupErr == nil {
		t.Fatal("refused probe command stored its key")
	}
}
