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

package service

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// NewHostProposerAdapter
// ---------------------------------------------------------------------------

func TestNewHostProposerAdapter_StoresHost(t *testing.T) {
	h := &mockHost{}
	adapter := NewHostProposerAdapter(h)
	if adapter.host != h {
		t.Fatal("NewHostProposerAdapter did not store the provided host")
	}
}

// ---------------------------------------------------------------------------
// SyncPropose - success
// ---------------------------------------------------------------------------

func TestHostProposerAdapter_SyncPropose_Success(t *testing.T) {
	h := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
	}
	adapter := NewHostProposerAdapter(h)

	err := adapter.SyncPropose(context.Background(), 1, []byte("cmd"))
	if err != nil {
		t.Fatalf("SyncPropose: expected nil error, got %v", err)
	}
}

func TestHostProposerAdapter_SyncPropose_DiscardsResult(t *testing.T) {
	h := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 42, Data: []byte("result-data")}, nil
		},
	}
	adapter := NewHostProposerAdapter(h)

	// The adapter only returns error; the sm.Result is discarded.
	err := adapter.SyncPropose(context.Background(), 1, []byte("cmd"))
	if err != nil {
		t.Fatalf("SyncPropose: expected nil error, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// SyncPropose - error propagation
// ---------------------------------------------------------------------------

func TestHostProposerAdapter_SyncPropose_Error(t *testing.T) {
	proposeErr := errors.New("raft: proposal dropped")
	h := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, proposeErr
		},
	}
	adapter := NewHostProposerAdapter(h)

	err := adapter.SyncPropose(context.Background(), 1, []byte("cmd"))
	if err == nil {
		t.Fatal("SyncPropose: expected error, got nil")
	}
	if !errors.Is(err, proposeErr) {
		t.Errorf("SyncPropose: got %v, want %v", err, proposeErr)
	}
}

func TestHostProposerAdapter_SyncPropose_ErrorPreservesIdentity(t *testing.T) {
	sentinel := errors.New("sentinel error")
	h := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}
	adapter := NewHostProposerAdapter(h)

	err := adapter.SyncPropose(context.Background(), 5, []byte("data"))
	if err != sentinel {
		t.Errorf("SyncPropose: error identity not preserved: got %p, want %p", err, sentinel)
	}
}

// ---------------------------------------------------------------------------
// SyncPropose - argument passthrough
// ---------------------------------------------------------------------------

func TestHostProposerAdapter_SyncPropose_PassesShardIDAndCmd(t *testing.T) {
	var capturedShardID uint64
	var capturedCmd []byte

	h := &mockHost{
		syncProposeFn: func(_ context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
			capturedShardID = shardID
			capturedCmd = cmd
			return sm.Result{}, nil
		},
	}
	adapter := NewHostProposerAdapter(h)

	wantShardID := uint64(42)
	wantCmd := []byte("test-command-payload")

	err := adapter.SyncPropose(context.Background(), wantShardID, wantCmd)
	if err != nil {
		t.Fatalf("SyncPropose: unexpected error: %v", err)
	}

	if capturedShardID != wantShardID {
		t.Errorf("shardID: got %d, want %d", capturedShardID, wantShardID)
	}
	if !bytes.Equal(capturedCmd, wantCmd) {
		t.Errorf("cmd: got %q, want %q", capturedCmd, wantCmd)
	}
}

func TestHostProposerAdapter_SyncPropose_PassesContext(t *testing.T) {
	type ctxKey struct{}
	var capturedCtx context.Context

	h := &mockHost{
		syncProposeFn: func(ctx context.Context, _ uint64, _ []byte) (sm.Result, error) {
			capturedCtx = ctx
			return sm.Result{}, nil
		},
	}
	adapter := NewHostProposerAdapter(h)

	ctx := context.WithValue(context.Background(), ctxKey{}, "test-value")
	err := adapter.SyncPropose(ctx, 1, []byte("cmd"))
	if err != nil {
		t.Fatalf("SyncPropose: unexpected error: %v", err)
	}

	if capturedCtx == nil {
		t.Fatal("SyncPropose: context was not passed to host")
	}
	val, ok := capturedCtx.Value(ctxKey{}).(string)
	if !ok || val != "test-value" {
		t.Errorf("SyncPropose: context value not preserved: got %q, want %q", val, "test-value")
	}
}

// ---------------------------------------------------------------------------
// SyncPropose - canceled context
// ---------------------------------------------------------------------------

func TestHostProposerAdapter_SyncPropose_CanceledContext(t *testing.T) {
	h := &mockHost{
		syncProposeFn: func(ctx context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, ctx.Err()
		},
	}
	adapter := NewHostProposerAdapter(h)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := adapter.SyncPropose(ctx, 1, []byte("cmd"))
	if err == nil {
		t.Fatal("SyncPropose: expected error for canceled context, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("SyncPropose: got %v, want context.Canceled", err)
	}
}

func TestHostProposerAdapter_SyncPropose_CanceledContextErrorIdentity(t *testing.T) {
	h := &mockHost{
		syncProposeFn: func(ctx context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, ctx.Err()
		},
	}
	adapter := NewHostProposerAdapter(h)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := adapter.SyncPropose(ctx, 7, []byte("payload"))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("SyncPropose: error should wrap context.Canceled, got %v", err)
	}
}

// oversizedKey is one byte past what the two-byte key length field can
// describe, so every encoder that frames a key refuses it.
func oversizedKey() string { return strings.Repeat("k", protocol.MaxUint16Field+2) }

// refusingHost fails the test if a proposal is ever made. Nothing may reach the
// cluster once encoding has been refused.
func refusingHost(t *testing.T) *mockHost {
	t.Helper()
	return &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			t.Fatal("the host was asked to propose a command that could not be encoded")
			return sm.Result{}, nil
		},
	}
}

// A request that cannot be encoded is the CALLER's error, and the services must
// say so.
//
// Encoding used to be infallible. Now that the encoders refuse a field longer
// than its length field can describe, every call site had a new failure to
// report — and reported it as ProposeError, "the Raft proposal failed", for a
// proposal that was never attempted. The transports map ProposeError to gRPC
// Internal and HTTP 500, so an oversized key told the caller the cluster was
// broken: an operational alert fires, and a client retrying on 5xx retries an
// input that can never succeed (go-qrdb#52).
//
// Each subtest also proves the host was never called, because "never proposed"
// is the fact that makes this a client error rather than an infrastructure one.
func TestServices_AnUnencodableRequestIsAClientErrorAndNeverProposes(t *testing.T) {
	ctx := context.Background()
	long := oversizedKey()

	// qrdbFramed marks the calls whose command is built by THIS repo's
	// pkg/protocol encoders, so the cause is a *protocol.FieldTooLongError. The
	// base KV plane is framed by go-quicraft's kv encoders instead, which carry
	// their own equivalent bound and their own error type — the classification
	// as a client error is what both must share, not the cause type.
	for _, tc := range []struct {
		name       string
		qrdbFramed bool
		call       func(*testing.T, Host) error
	}{
		{"KVService.Put", false, func(_ *testing.T, h Host) error {
			return NewKVService(h, 1).Put(ctx, long, []byte("v"))
		}},
		{"KVService.Delete", false, func(_ *testing.T, h Host) error {
			return NewKVService(h, 1).Delete(ctx, long)
		}},
		{"KVService.PutIfAbsent", false, func(_ *testing.T, h Host) error {
			_, err := NewKVService(h, 1).PutIfAbsent(ctx, long, []byte("v"))
			return err
		}},
		{"MVCCKVService.Put", true, func(_ *testing.T, h Host) error {
			return NewMVCCKVService(h, 1).Put(ctx, long, []byte("v"))
		}},
		{"MVCCKVService.Delete", true, func(_ *testing.T, h Host) error {
			return NewMVCCKVService(h, 1).Delete(ctx, long)
		}},
		{"MVCCKVService.CompareAndDelete", true, func(_ *testing.T, h Host) error {
			_, err := NewMVCCKVService(h, 1).CompareAndDelete(ctx, long, []byte("v"))
			return err
		}},
		{"IndexService.CreateIndex", true, func(_ *testing.T, h Host) error {
			return NewIndexService(h, 1).CreateIndex(ctx, long, "field", IndexConfig{})
		}},
		{"IndexService.DropIndex", true, func(_ *testing.T, h Host) error {
			return NewIndexService(h, 1).DropIndex(ctx, long)
		}},
		// The time-series plane frames its metric in a TWO-byte field of its
		// own, unrelated to protocol.MaxClientKeyLength (a metric name is not
		// a KV key) — see
		// TestFramedPlanes_RefuseAKeyThePolicyRefusesEvenThoughTheFrameCouldHoldIt
		// for the key-length policy's own refusal on the transaction and
		// batch planes.
		{"TimeSeriesService.Write/metric", true, func(_ *testing.T, h Host) error {
			return NewTimeSeriesService(h, 1).Write(ctx, long, 1, time.Unix(0, 0), nil)
		}},
		{"TimeSeriesService.Write/tag value", true, func(_ *testing.T, h Host) error {
			return NewTimeSeriesService(h, 1).Write(ctx, "m", 1, time.Unix(0, 0),
				map[string]string{"host": long})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(t, refusingHost(t))
			if err == nil {
				t.Fatal("an unencodable request returned no error")
			}

			var encodeErr *EncodeRequestError
			if !errors.As(err, &encodeErr) {
				t.Fatalf("error = %T (%v), want *EncodeRequestError — a ProposeError "+
					"here maps to Internal/500 and reports a healthy cluster as broken",
					err, err)
			}

			var proposeErr *ProposeError
			if errors.As(err, &proposeErr) {
				t.Fatal("the error is still a ProposeError; no proposal was made, so " +
					"it must not claim one failed")
			}

			// The root cause stays reachable, so a caller can see WHICH field
			// was too long without parsing a message.
			if errors.Unwrap(err) == nil {
				t.Fatalf("the cause did not survive wrapping: %v", err)
			}
			if tc.qrdbFramed {
				var tooLong *protocol.FieldTooLongError
				if !errors.As(err, &tooLong) {
					t.Fatalf("cause = %v, want a *protocol.FieldTooLongError naming the field", err)
				}
			}
		})
	}
}

// The classification must not swallow real proposal failures: a request that
// encodes fine and fails at the cluster is still a ProposeError.
func TestServices_AGenuineProposalFailureIsStillAProposeError(t *testing.T) {
	sentinel := errors.New("raft is down")
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	err := NewMVCCKVService(host, 1).Put(context.Background(), "small", []byte("v"))
	if err == nil {
		t.Fatal("a failing proposal returned no error")
	}
	var encodeErr *EncodeRequestError
	if errors.As(err, &encodeErr) {
		t.Fatalf("a cluster failure was reported as a client error: %v", err)
	}
}

// TestFramedPlanes_RefuseAKeyThePolicyRefusesEvenThoughTheFrameCouldHoldIt
// pins the inverse of what this file used to assert. The transaction and
// batch planes frame a key in a FOUR-byte length field (EncodeCompare,
// EncodeOp), wide enough on its own to hold a 65,537-byte key the two-byte
// planes (go-quicraft's kv encoders, EncodeCompareAndSwap/
// EncodeCompareAndDelete) refuse outright. That used to mean the four-byte
// planes accepted it (go-qrdb#52). The owner's global key-length policy
// (protocol.MaxClientKeyLength, go-qrdb#592) now refuses any key over
// 65,535 bytes identically everywhere a client names a point key, whichever
// plane frames it and however wide that plane's own field is — a key's
// validity must not depend on which encoder happens to carry it. EncodeOp's
// one exemption, OpMVCCRange, is not reachable from Compare or a plain Put
// op, so it does not apply here.
func TestFramedPlanes_RefuseAKeyThePolicyRefusesEvenThoughTheFrameCouldHoldIt(t *testing.T) {
	long := oversizedKey()
	host := refusingHost(t)

	_, err := NewTransactionService(host, 1).Execute(context.Background(),
		[]Compare{{Key: []byte(long), Target: CompareValue, Result: CompareEqual, Value: []byte("v")}},
		nil, nil)
	assertKeyTooLongClientError(t, "transaction plane", err)

	_, err = NewBatchService(host, 1).Execute(context.Background(),
		[]Op{{Type: OpPut, Key: []byte(long), Value: []byte("v")}})
	assertKeyTooLongClientError(t, "batch plane", err)
}

// assertKeyTooLongClientError is TestServices_AnUnencodableRequestIsAClientErrorAndNeverProposes's
// assertion block, factored out so the transaction/batch key-length refusal
// can share it: a client error (never a ProposeError, since refusingHost
// fails the test if a proposal is attempted at all), wrapping a
// *protocol.KeyTooLongError a caller can match without parsing a message.
func assertKeyTooLongClientError(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: an over-long key returned no error", label)
	}
	var encodeErr *EncodeRequestError
	if !errors.As(err, &encodeErr) {
		t.Fatalf("%s: error = %T (%v), want *EncodeRequestError", label, err, err)
	}
	var proposeErr *ProposeError
	if errors.As(err, &proposeErr) {
		t.Fatalf("%s: the error is still a ProposeError; no proposal was made", label)
	}
	var tooLong *protocol.KeyTooLongError
	if !errors.As(err, &tooLong) {
		t.Fatalf("%s: cause = %v, want a *protocol.KeyTooLongError", label, err)
	}
}

// neverProposingHost fails the test if anything is proposed: an invalid key must be
// refused before it reaches consensus.
func neverProposingHost(t *testing.T) *mockHost {
	t.Helper()
	fail := func() { t.Error("an empty-key request was proposed; it must be refused first") }
	return &mockHost{
		syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			fail()
			return sm.Result{}, nil
		},
		proposeWithModeFn: func(context.Context, uint64, []byte, writemode.Mode) (sm.Result, error) {
			fail()
			return sm.Result{}, nil
		},
	}
}

func assertInvalidKey(t *testing.T, err error) {
	t.Helper()
	var ik *InvalidKeyError
	var ere *EncodeRequestError
	if !errors.As(err, &ik) || !errors.As(err, &ere) {
		t.Fatalf("err = %v (%T); want an InvalidKeyError inside an EncodeRequestError", err, err)
	}
	if ik.Error() == "" {
		t.Error("InvalidKeyError has an empty message")
	}
	if !errors.Is(err, ErrNotStored) {
		t.Error("a request refused before proposal must report ErrNotStored")
	}
}

// TestTransactionService_RefusesEmptyKeysBeforeProposing is the proposer half
// of go-qrdb#136's review finding B1: every state machine refuses an empty
// key at apply, and the transaction service refuses it without a round through
// consensus — in a compare, in a success op and in a failure op.
func TestTransactionService_RefusesEmptyKeysBeforeProposing(t *testing.T) {
	ok := Op{Type: OpPut, Key: []byte("k"), Value: []byte("v")}
	bad := Op{Type: OpPut, Value: []byte("v")}
	cases := map[string]struct {
		compares         []Compare
		success, failure []Op
	}{
		"compare":    {compares: []Compare{{Target: CompareVersion}}, success: []Op{ok}},
		"success op": {success: []Op{ok, bad}},
		"failure op": {success: []Op{ok}, failure: []Op{bad}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc := NewTransactionService(neverProposingHost(t), 1)
			_, err := svc.Execute(context.Background(), tc.compares, tc.success, tc.failure)
			assertInvalidKey(t, err)
			_, err = svc.ExecuteWithMode(context.Background(), tc.compares, tc.success, tc.failure, writemode.Sync)
			assertInvalidKey(t, err)
		})
	}
}

// TestBatchService_RefusesEmptyKeysBeforeProposing is the batch service's
// half: a put or delete naming an empty key refuses the whole batch unproposed.
func TestBatchService_RefusesEmptyKeysBeforeProposing(t *testing.T) {
	for name, bad := range map[string]Op{
		"put":    {Type: OpPut, Value: []byte("v")},
		"delete": {Type: OpDelete},
	} {
		t.Run(name, func(t *testing.T) {
			svc := NewBatchService(neverProposingHost(t), 1)
			ops := []Op{{Type: OpPut, Key: []byte("k"), Value: []byte("v")}, bad}
			_, err := svc.Execute(context.Background(), ops)
			assertInvalidKey(t, err)
			_, err = svc.ExecuteWithMode(context.Background(), ops, writemode.Sync)
			assertInvalidKey(t, err)
		})
	}
}
