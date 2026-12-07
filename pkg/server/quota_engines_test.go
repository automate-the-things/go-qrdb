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

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// M-1 — storage quota enforcement on the Batch and Transaction engines, which
// commit KV/MVCC Puts directly to the host, bypassing the wrapped KV/MVCC
// servicers. Before the fix applyQuota wrapped only KV+MVCC, so batched and
// transactional writes were not metered against MaxStorageBytes.
// ---------------------------------------------------------------------------

// countingBatch is an inner BatchServicer that records whether it was reached,
// so a quota rejection (which must short-circuit before the inner call) is
// observable.
type countingBatch struct {
	service.BatchServicer
	executed int
}

func (m *countingBatch) Execute(_ context.Context, _ []service.Op) (*service.BatchResponse, error) {
	m.executed++
	return nil, nil
}

func (m *countingBatch) ExecuteWithMode(_ context.Context, _ []service.Op, _ writemode.Mode) (*service.BatchResponse, error) {
	m.executed++
	return nil, nil
}

func (m *countingBatch) ExecuteEntity(_ context.Context, _ *service.BatchEntityRequest) (*service.BatchEntityResponse, error) {
	m.executed++
	return &service.BatchEntityResponse{}, nil
}

func putOp(n int) service.Op {
	return service.Op{Type: service.OpPut, Key: []byte("k"), Value: make([]byte, n)}
}

func TestQuotaBatchService_EnforcesAndAccounts(t *testing.T) {
	inner := &countingBatch{}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaBatchService(inner, acct, "t1", 100)
	ctx := context.Background()

	// A batch within the limit is admitted and accounted.
	if _, err := q.Execute(ctx, []service.Op{putOp(60)}); err != nil {
		t.Fatalf("Execute within limit: %v", err)
	}
	if acct.Usage("t1") != 60 {
		t.Fatalf("usage = %d, want 60", acct.Usage("t1"))
	}
	if inner.executed != 1 {
		t.Fatalf("inner Execute calls = %d, want 1", inner.executed)
	}

	// A batch that would exceed MaxStorageBytes is rejected before consensus.
	_, err := q.Execute(ctx, []service.Op{putOp(50)})
	var ee *quota.ExceededError
	if !errors.As(err, &ee) {
		t.Fatalf("over-limit Execute err = %v, want *quota.ExceededError", err)
	}
	if inner.executed != 1 {
		t.Fatalf("rejected batch must not reach inner store (executed=%d)", inner.executed)
	}
	if acct.Usage("t1") != 60 {
		t.Fatalf("usage after rejection = %d, want 60", acct.Usage("t1"))
	}
}

func TestQuotaBatchService_ExecuteWithModeAndEntityEnforce(t *testing.T) {
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaBatchService(&countingBatch{}, acct, "t1", 100)
	ctx := context.Background()

	_, err := q.ExecuteWithMode(ctx, []service.Op{putOp(200)}, writemode.Mode(0))
	var ee *quota.ExceededError
	if !errors.As(err, &ee) {
		t.Fatalf("ExecuteWithMode over-limit err = %v, want *quota.ExceededError", err)
	}

	_, err = q.ExecuteEntity(ctx, &service.BatchEntityRequest{
		Ops: []service.BatchEntityOp{{Type: "put", ID: "e", Data: make([]byte, 200)}},
	})
	if !errors.As(err, &ee) {
		t.Fatalf("ExecuteEntity over-limit err = %v, want *quota.ExceededError", err)
	}
}

func TestQuotaBatchService_InnerErrorReleases(t *testing.T) {
	inner := &failingBatch{err: errBoom}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaBatchService(inner, acct, "t1", 1000)
	ctx := context.Background()

	if _, err := q.Execute(ctx, []service.Op{putOp(100)}); !errors.Is(err, errBoom) {
		t.Fatalf("Execute err = %v, want errBoom", err)
	}
	if acct.Usage("t1") != 0 {
		t.Fatalf("usage after failed batch = %d, want 0 (released)", acct.Usage("t1"))
	}
}

type failingBatch struct {
	service.BatchServicer
	err error
}

func (m *failingBatch) Execute(_ context.Context, _ []service.Op) (*service.BatchResponse, error) {
	return nil, m.err
}

// countingTxn is an inner TransactionServicer that records reach-through.
type countingTxn struct {
	service.TransactionServicer
	executed int
}

func (m *countingTxn) Execute(_ context.Context, _ []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
	m.executed++
	return &service.TransactionResponse{}, nil
}

func TestQuotaTransactionService_EnforcesLargerBranch(t *testing.T) {
	inner := &countingTxn{}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaTransactionService(inner, acct, "t1", 100)
	ctx := context.Background()

	// The failure branch (120 bytes) is larger than the success branch (10) and
	// exceeds the limit, so the transaction is rejected even though the success
	// branch would fit — the admitted amount must cover whichever branch runs.
	_, err := q.Execute(ctx,
		[]service.Compare{{Key: []byte("k")}},
		[]service.Op{putOp(10)},
		[]service.Op{putOp(120)})
	var ee *quota.ExceededError
	if !errors.As(err, &ee) {
		t.Fatalf("over-limit transaction err = %v, want *quota.ExceededError", err)
	}
	if inner.executed != 0 {
		t.Fatalf("rejected transaction must not reach inner store (executed=%d)", inner.executed)
	}

	// A transaction whose larger branch fits is admitted.
	if _, err := q.Execute(ctx, nil, []service.Op{putOp(40)}, []service.Op{putOp(80)}); err != nil {
		t.Fatalf("within-limit transaction: %v", err)
	}
	if acct.Usage("t1") != 80 {
		t.Fatalf("usage = %d, want 80 (larger branch)", acct.Usage("t1"))
	}
}

// errBoomNotStored is errBoom proven not stored: the only kind of inner
// error after which the transaction quota wrapper gives the bytes back.
var errBoomNotStored = fmt.Errorf("%w: %w", errBoom, service.ErrNotStored)

// TestQuotaTransactionService_UnknownOutcomeKeepsCharge pins that a
// transaction whose outcome is unknown keeps its bytes charged: a proposal
// can commit and then lose its response, so releasing would leave durable
// data outside the quota.
func TestQuotaTransactionService_UnknownOutcomeKeepsCharge(t *testing.T) {
	unknown := fmt.Errorf("propose: %w", service.ErrOutcomeUnknown)
	for _, tc := range []struct {
		name string
		run  func(q *quotaTransactionService) error
		want int64
	}{
		{"Execute", func(q *quotaTransactionService) error {
			_, err := q.Execute(context.Background(), nil, []service.Op{putOp(100)}, nil)
			return err
		}, 100},
		{"ExecuteWithMode", func(q *quotaTransactionService) error {
			_, err := q.ExecuteWithMode(context.Background(), nil, []service.Op{putOp(50)}, nil, writemode.Mode(0))
			return err
		}, 50},
		{"ExecuteEntity", func(q *quotaTransactionService) error {
			_, err := q.ExecuteEntity(context.Background(), &service.TransactionEntityRequest{
				Success: []service.TransactionEntityOp{{Type: "put", Data: make([]byte, 30)}},
			})
			return err
		}, 30},
	} {
		for _, inErr := range []error{unknown, errBoom} {
			t.Run(tc.name+"/"+inErr.Error(), func(t *testing.T) {
				acct, _ := newTestAccountant(t, nil)
				q := newQuotaTransactionService(&countingTxService{err: inErr}, acct, "t1", 1000)
				if err := tc.run(q); !errors.Is(err, inErr) {
					t.Fatalf("err = %v, want %v", err, inErr)
				}
				if got := acct.Usage("t1"); got != tc.want {
					t.Fatalf("usage after an unknown outcome = %d, want %d (kept charged)", got, tc.want)
				}
			})
		}
	}
}

// readsInactiveHost answers the feature gate as a raft group that has not
// activated transaction-reads yet. The transaction service refuses a read
// before it touches the host, so the embedded Host is never called.
// TestQuotaTransaction_ConfinementRefusalReleasesBytes: a transaction the
// real hard-confinement wrapper refuses before proposing (an ordinary put
// next to a compare on a confined key) stores nothing, so the quota wrapper
// gives back every byte it reserved for the put (#1716 Codex P1).
func TestQuotaTransaction_ConfinementRefusalReleasesBytes(t *testing.T) {
	inner := &countingTxService{}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaTransactionService(service.NewHardConfinedTransaction(inner), acct, "t1", 1000)
	compares := []service.Compare{{Key: []byte("__sys:cert_delegation_policy/t1/p"), Result: service.CompareEqual}}
	ops := []service.Op{putOp(50)}
	for i := 0; i < 3; i++ {
		_, err := q.Execute(context.Background(), compares, ops, nil)
		var confined *service.HardConfinedKeyError
		if !errors.As(err, &confined) {
			t.Fatalf("err = %v, want *HardConfinedKeyError", err)
		}
	}
	if got := acct.Usage("t1"); got != 0 {
		t.Fatalf("usage after confinement refusals = %d, want 0", got)
	}
}

// A transaction whose compares fail runs its failure branch, so only that
// branch's put bytes stay charged. A SQLite commit whose read check is
// beaten by another writer is such a transaction with an empty failure
// branch: it stores nothing and must keep nothing (#1716 Codex round 31).
func TestQuotaTransaction_FailedCompareSettlesToAppliedBranch(t *testing.T) {
	ctx := context.Background()
	compares := []service.Compare{{Key: []byte("k"), Result: service.CompareEqual}}
	for _, tc := range []struct {
		name          string
		compareFailed bool
		failure       []service.Op
		want          int64
	}{
		{name: "conflict, empty failure branch", compareFailed: true, want: 0},
		{name: "conflict, failure branch puts", compareFailed: true, failure: []service.Op{putOp(20)}, want: 3 * 20},
		{name: "compares held", compareFailed: false, failure: []service.Op{putOp(20)}, want: 3 * 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, call := range []string{"Execute", "ExecuteWithMode", "ExecuteEntity"} {
				t.Run(call, func(t *testing.T) {
					acct, _ := newTestAccountant(t, nil)
					q := newQuotaTransactionService(&countingTxService{compareFailed: tc.compareFailed}, acct, "t1", 1000)
					for i := 0; i < 3; i++ {
						var err error
						switch call {
						case "Execute":
							_, err = q.Execute(ctx, compares, []service.Op{putOp(50)}, tc.failure)
						case "ExecuteWithMode":
							_, err = q.ExecuteWithMode(ctx, compares, []service.Op{putOp(50)}, tc.failure, writemode.Mode(0))
						case "ExecuteEntity":
							req := &service.TransactionEntityRequest{Success: []service.TransactionEntityOp{{Type: "put", Data: make([]byte, 50)}}}
							for _, op := range tc.failure {
								req.Failure = append(req.Failure, service.TransactionEntityOp{Type: "put", Data: op.Value})
							}
							_, err = q.ExecuteEntity(ctx, req)
						}
						if err != nil {
							t.Fatalf("%s: %v", call, err)
						}
					}
					if got := acct.Usage("t1"); got != tc.want {
						t.Fatalf("usage = %d, want %d", got, tc.want)
					}
				})
			}
		})
	}
}

type readsInactiveHost struct {
	service.Host
}

func (readsInactiveHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.TransactionReads
}

var _ service.FeatureGatedHost = readsInactiveHost{}

// TestQuotaTransactionService_ReadsGateRefusalReleasesReservation pins that
// a transaction the real TransactionService refuses before proposing
// (transaction-reads inactive) gives back the bytes its puts reserved,
// while the caller still sees the *feature.NotActiveError.
func TestQuotaTransactionService_ReadsGateRefusalReleasesReservation(t *testing.T) {
	get := service.Op{Type: service.OpGet, Key: []byte("k")}
	rng := service.Op{Type: service.OpRange, Key: []byte("a"), RangeEnd: []byte("z")}
	for _, tc := range []struct {
		name string
		run  func(q *quotaTransactionService) error
	}{
		{"Execute/get", func(q *quotaTransactionService) error {
			_, err := q.Execute(context.Background(), nil, []service.Op{putOp(100), get}, nil)
			return err
		}},
		{"Execute/range", func(q *quotaTransactionService) error {
			_, err := q.Execute(context.Background(), nil, []service.Op{putOp(100)}, []service.Op{rng})
			return err
		}},
		{"ExecuteWithMode/get", func(q *quotaTransactionService) error {
			_, err := q.ExecuteWithMode(context.Background(), nil, []service.Op{putOp(50), get}, nil, writemode.Mode(0))
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acct, _ := newTestAccountant(t, nil)
			inner := service.NewTransactionService(readsInactiveHost{}, 1)
			q := newQuotaTransactionService(inner, acct, "t1", 1000)
			err := tc.run(q)
			var nae *feature.NotActiveError
			if !errors.As(err, &nae) || nae.Feature != featuregate.TransactionReads {
				t.Fatalf("err = %v, want *feature.NotActiveError for %s", err, featuregate.TransactionReads)
			}
			if !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("err = %v, want it to match service.ErrNotStored", err)
			}
			if got := acct.Usage("t1"); got != 0 {
				t.Fatalf("usage after a gate refusal = %d, want 0 (reservation released)", got)
			}
		})
	}
}

// lostResponseTxn commits the transaction, then loses its response the way a
// proposal that applied but timed out does.
type lostResponseTxn struct {
	service.TransactionServicer
}

func (l lostResponseTxn) Execute(ctx context.Context, compares []service.Compare, successOps, failureOps []service.Op) (*service.TransactionResponse, error) {
	if _, err := l.TransactionServicer.Execute(ctx, compares, successOps, failureOps); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("response lost: %w", service.ErrOutcomeUnknown)
}

// TestQuotaTransactionService_CommittedLostResponseKeepsCharge pins, over a
// real transaction service, that a transaction which committed and then lost
// its response keeps its bytes charged: they are stored.
func TestQuotaTransactionService_CommittedLostResponseKeepsCharge(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			mvcc, err := reg.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(lostResponseTxn{txn}, acct, lockTenantA, 1<<20)
			ops := []service.Op{{Type: service.OpPut, Key: []byte("lost-response"), Value: make([]byte, 64)}}
			if _, err := q.Execute(t.Context(), nil, ops, nil); !errors.Is(err, service.ErrOutcomeUnknown) {
				t.Fatalf("Execute = %v, want ErrOutcomeUnknown", err)
			}
			if _, err := mvcc.GetRevision(t.Context(), "lost-response"); err != nil {
				t.Fatalf("the committed value is not stored: %v", err)
			}
			if got, want := acct.Usage(lockTenantA), int64(branchPutBytes(ops, nil)); got != want || want == 0 {
				t.Fatalf("usage after a lost response = %d, want %d (kept charged)", got, want)
			}
		})
	}
}

func TestQuotaTransactionService_NotStoredErrorReleases(t *testing.T) {
	inner := &failingTxn{err: errBoomNotStored}
	acct, _ := newTestAccountant(t, nil)
	q := newQuotaTransactionService(inner, acct, "t1", 1000)
	ctx := context.Background()

	if _, err := q.Execute(ctx, nil, []service.Op{putOp(100)}, nil); !errors.Is(err, errBoom) {
		t.Fatalf("Execute err = %v, want errBoom", err)
	}
	if acct.Usage("t1") != 0 {
		t.Fatalf("usage after failed transaction = %d, want 0 (released)", acct.Usage("t1"))
	}
}

type failingTxn struct {
	service.TransactionServicer
	err error
}

func (m *failingTxn) Execute(_ context.Context, _ []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
	return nil, m.err
}
