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

package service

import (
	"bytes"
	"context"
	stderrors "errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

const erasedRecordKey = "acme/__sys:dek/keys/orders"

func swapErasing(host Host, key string) (bool, error) {
	return SwapErasingHistory(context.Background(), NewKVService(host, 1), key, []byte("old"), []byte("new"))
}

// The swap is one command, so the write and the removal commit together; its
// answer is the state machine's.
func TestKVService_SwapErasingHistory_ProposesOneCommand(t *testing.T) {
	for name, tc := range map[string]struct {
		result uint64
		want   bool
	}{
		"swapped":     {protocol.ResultSwapped, true},
		"not swapped": {0, false},
	} {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{Value: tc.result})
			for hostName, host := range map[string]Host{
				"gated":   &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}},
				"ungated": inner,
			} {
				*cmds = nil
				swapped, err := swapErasing(host, erasedRecordKey)
				if err != nil || swapped != tc.want {
					t.Fatalf("%s: SwapErasingHistory = %v, %v; want %v", hostName, swapped, err, tc.want)
				}
				want, err := protocol.EncodeSwapErasingHistory([]byte(erasedRecordKey), []byte("old"), []byte("new"))
				if err != nil {
					t.Fatalf("EncodeSwapErasingHistory: %v", err)
				}
				if len(*cmds) != 1 || !bytes.Equal((*cmds)[0], want) {
					t.Fatalf("%s: proposed %x, want the one command %x", hostName, *cmds, want)
				}
			}
		})
	}
}

// A shard with a member that cannot apply the command is never sent one.
func TestKVService_SwapErasingHistory_RefusedUntilTheGateIsActive(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{Value: protocol.ResultSwapped})
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: false, 2: true}}

	swapped, err := swapErasing(host, erasedRecordKey)
	var notActive *feature.NotActiveError
	if swapped || !stderrors.As(err, &notActive) || notActive.Feature != featuregate.KeyHistoryErase || notActive.ShardID != 1 {
		t.Fatalf("SwapErasingHistory on an inactive gate = %v, %v; want a key-history-erase NotActiveError for shard 1", swapped, err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("an inactive gate still proposed %d commands", len(*cmds))
	}
}

// A service that is not a *KVService cannot send the command, and a plain
// swap in its place would leave the earlier revisions behind.
func TestSwapErasingHistory_RefusesAnotherService(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{Value: protocol.ResultSwapped})
	wrapped := struct{ KVServicer }{NewKVService(inner, 1)}

	swapped, err := SwapErasingHistory(context.Background(), wrapped, erasedRecordKey, []byte("old"), []byte("new"))
	if swapped || !stderrors.Is(err, kvstore.ErrHistoryEraseUnsupported) || len(*cmds) != 0 {
		t.Fatalf("SwapErasingHistory = %v, %v after %d proposals; want ErrHistoryEraseUnsupported and none", swapped, err, len(*cmds))
	}
}

func TestKVService_SwapErasingHistory_Failures(t *testing.T) {
	t.Run("an unframeable key never reaches consensus", func(t *testing.T) {
		inner, cmds := recordingHost(sm.Result{Value: protocol.ResultSwapped})
		_, err := swapErasing(inner, string(make([]byte, protocol.MaxClientKeyLength+1)))
		var encodeErr *EncodeRequestError
		if !stderrors.As(err, &encodeErr) || len(*cmds) != 0 {
			t.Fatalf("an oversize key = %v after %d proposals, want an EncodeRequestError and none", err, len(*cmds))
		}
	})
	t.Run("a NotLeader proposal names the leader", func(t *testing.T) {
		host := &mockHost{syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
		}}
		var notLeader *NotLeaderError
		if _, err := swapErasing(host, erasedRecordKey); !stderrors.As(err, &notLeader) {
			t.Fatalf("SwapErasingHistory = %T (%v), want *NotLeaderError", err, err)
		}
	})
	t.Run("a state machine's refusal is an error, not a lost compare", func(t *testing.T) {
		inner, _ := recordingHost(sm.Result{Data: protocol.EncodeCapabilityError("not a named data key's record")})
		var unsupported *CapabilityUnsupportedError
		if _, err := swapErasing(inner, "users/alice"); !stderrors.As(err, &unsupported) {
			t.Fatalf("SwapErasingHistory = %T (%v), want *CapabilityUnsupportedError", err, err)
		}
	})
}
