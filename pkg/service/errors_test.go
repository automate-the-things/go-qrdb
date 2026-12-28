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
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// ---------------------------------------------------------------------------
// RevisionCompactedError
// ---------------------------------------------------------------------------

func TestRevisionCompactedError_Message(t *testing.T) {
	err := &RevisionCompactedError{Requested: 5, Compacted: 10}
	want := "service: revision 5 has been compacted (earliest available: 10)"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestRevisionCompactedError_ErrorsAs(t *testing.T) {
	var err error = &RevisionCompactedError{Requested: 3, Compacted: 7}

	var target *RevisionCompactedError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *RevisionCompactedError")
	}
	if target.Requested != 3 || target.Compacted != 7 {
		t.Fatalf("expected Requested=3, Compacted=7, got %d, %d", target.Requested, target.Compacted)
	}
}

// ---------------------------------------------------------------------------
// RevisionNotFoundError
// ---------------------------------------------------------------------------

func TestRevisionNotFoundError_Message(t *testing.T) {
	err := &RevisionNotFoundError{Revision: 99}
	want := "service: revision not found: 99"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestRevisionNotFoundError_ErrorsAs(t *testing.T) {
	var err error = &RevisionNotFoundError{Revision: 42}

	var target *RevisionNotFoundError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *RevisionNotFoundError")
	}
	if target.Revision != 42 {
		t.Fatalf("expected Revision=42, got %d", target.Revision)
	}
}

// ---------------------------------------------------------------------------
// TransactionConflictError
// ---------------------------------------------------------------------------

func TestTransactionConflictError_Message(t *testing.T) {
	err := &TransactionConflictError{Key: "config/db"}
	want := "service: transaction conflict on key: config/db"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestTransactionConflictError_ErrorsAs(t *testing.T) {
	var err error = &TransactionConflictError{Key: "x"}

	var target *TransactionConflictError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *TransactionConflictError")
	}
	if target.Key != "x" {
		t.Fatalf("expected Key 'x', got %q", target.Key)
	}
}

// ---------------------------------------------------------------------------
// WatchCanceledError
// ---------------------------------------------------------------------------

func TestWatchCanceledError_Message(t *testing.T) {
	err := &WatchCanceledError{Reason: "compaction past watcher revision"}
	want := "service: watch canceled: compaction past watcher revision"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestWatchCanceledError_ErrorsAs(t *testing.T) {
	var err error = &WatchCanceledError{Reason: "shutdown"}

	var target *WatchCanceledError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *WatchCanceledError")
	}
	if target.Reason != "shutdown" {
		t.Fatalf("expected Reason 'shutdown', got %q", target.Reason)
	}
}

// ---------------------------------------------------------------------------
// LeaseNotFoundError
// ---------------------------------------------------------------------------

func TestLeaseNotFoundError_Message(t *testing.T) {
	err := &LeaseNotFoundError{LeaseID: 100}
	want := "service: lease not found: 100"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestLeaseNotFoundError_ErrorsAs(t *testing.T) {
	var err error = &LeaseNotFoundError{LeaseID: 55}

	var target *LeaseNotFoundError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *LeaseNotFoundError")
	}
	if target.LeaseID != 55 {
		t.Fatalf("expected LeaseID=55, got %d", target.LeaseID)
	}
}

// ---------------------------------------------------------------------------
// LeaseExpiredError
// ---------------------------------------------------------------------------

func TestLeaseExpiredError_Message(t *testing.T) {
	err := &LeaseExpiredError{LeaseID: 200}
	want := "service: lease expired: 200"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestLeaseExpiredError_ErrorsAs(t *testing.T) {
	var err error = &LeaseExpiredError{LeaseID: 88}

	var target *LeaseExpiredError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *LeaseExpiredError")
	}
	if target.LeaseID != 88 {
		t.Fatalf("expected LeaseID=88, got %d", target.LeaseID)
	}
}

// ---------------------------------------------------------------------------
// LeaseExistsError
// ---------------------------------------------------------------------------

func TestLeaseExistsError_Message(t *testing.T) {
	err := &LeaseExistsError{LeaseID: 300}
	want := "service: lease already exists: 300"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestLeaseExistsError_ErrorsAs(t *testing.T) {
	var err error = &LeaseExistsError{LeaseID: 77}

	var target *LeaseExistsError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *LeaseExistsError")
	}
	if target.LeaseID != 77 {
		t.Fatalf("expected LeaseID=77, got %d", target.LeaseID)
	}
}

// ---------------------------------------------------------------------------
// BatchError
// ---------------------------------------------------------------------------

func TestBatchError_Message(t *testing.T) {
	inner := &KeyNotFoundError{Key: "missing-key"}
	err := &BatchError{Index: 3, Err: inner}
	want := "service: batch operation 3 failed: service: key not found: missing-key"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestBatchError_Unwrap(t *testing.T) {
	inner := &KeyNotFoundError{Key: "k1"}
	err := &BatchError{Index: 0, Err: inner}

	unwrapped := err.Unwrap()
	if unwrapped != inner {
		t.Fatalf("expected Unwrap to return inner error, got %v", unwrapped)
	}

	var knf *KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatal("expected errors.As to traverse through BatchError.Unwrap")
	}
	if knf.Key != "k1" {
		t.Fatalf("expected Key 'k1', got %q", knf.Key)
	}
}

// ---------------------------------------------------------------------------
// IndexNotFoundError
// ---------------------------------------------------------------------------

func TestIndexNotFoundError_Message(t *testing.T) {
	err := &IndexNotFoundError{Name: "idx_users_email"}
	want := "service: index not found: idx_users_email"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestIndexNotFoundError_ErrorsAs(t *testing.T) {
	var err error = &IndexNotFoundError{Name: "idx"}

	var target *IndexNotFoundError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *IndexNotFoundError")
	}
	if target.Name != "idx" {
		t.Fatalf("expected Name 'idx', got %q", target.Name)
	}
}

// ---------------------------------------------------------------------------
// IndexExistsError
// ---------------------------------------------------------------------------

func TestIndexExistsError_Message(t *testing.T) {
	err := &IndexExistsError{Name: "idx_products_sku"}
	want := "service: index already exists: idx_products_sku"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestIndexExistsError_ErrorsAs(t *testing.T) {
	var err error = &IndexExistsError{Name: "dup"}

	var target *IndexExistsError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *IndexExistsError")
	}
	if target.Name != "dup" {
		t.Fatalf("expected Name 'dup', got %q", target.Name)
	}
}

// ---------------------------------------------------------------------------
// TimeSeriesError
// ---------------------------------------------------------------------------

func TestTimeSeriesError_Message(t *testing.T) {
	inner := errors.New("bucket overflow")
	err := &TimeSeriesError{Op: "insert", Err: inner}
	want := "service: timeseries insert failed: bucket overflow"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestTimeSeriesError_Unwrap(t *testing.T) {
	inner := errors.New("retention expired")
	err := &TimeSeriesError{Op: "query", Err: inner}

	unwrapped := err.Unwrap()
	if unwrapped != inner {
		t.Fatalf("expected Unwrap to return inner error, got %v", unwrapped)
	}
	if !errors.Is(err, inner) {
		t.Fatal("expected errors.Is to match inner error through Unwrap")
	}
}

// ---------------------------------------------------------------------------
// ConsistencyError
// ---------------------------------------------------------------------------

func TestConsistencyError_Message(t *testing.T) {
	err := &ConsistencyError{Level: "linearizable", Reason: "leader unavailable"}
	want := "service: consistency linearizable: leader unavailable"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestConsistencyError_ErrorsAs(t *testing.T) {
	var err error = &ConsistencyError{Level: "serializable", Reason: "timeout"}

	var target *ConsistencyError
	if !errors.As(err, &target) {
		t.Fatal("expected errors.As to match *ConsistencyError")
	}
	if target.Level != "serializable" {
		t.Fatalf("expected Level 'serializable', got %q", target.Level)
	}
	if target.Reason != "timeout" {
		t.Fatalf("expected Reason 'timeout', got %q", target.Reason)
	}
}

// ---------------------------------------------------------------------------
// checkResultError — SM-encoded application error detection (Bug 1)
// ---------------------------------------------------------------------------

// TestCheckResultError_EmptyData returns nil for a zero-value result so
// callers do not treat successful proposals as errors.
func TestCheckResultError_EmptyData(t *testing.T) {
	result := sm.Result{Value: 42}
	if err := checkResultError(result); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

// TestCheckResultError_KeyTooLong: a key the state machine refuses for its
// length reaches the caller as one the encoder refuses does, and only the
// exact refusal is read that way.
func TestCheckResultError_KeyTooLong(t *testing.T) {
	refusal := &protocol.KeyTooLongError{Length: 70000}
	assertKeyTooLongClientError(t, "refused at apply",
		checkResultError(sm.Result{Data: protocol.EncodeAppError(protocol.AppErrorInvalid, refusal.Error())}))

	for name, data := range map[string][]byte{
		"another kind": protocol.EncodeAppError(protocol.AppErrorFault, refusal.Error()),
		"wrapped":      protocol.EncodeAppError(protocol.AppErrorInvalid, "wrapped: "+refusal.Error()),
		"no length":    protocol.EncodeAppError(protocol.AppErrorInvalid, "protocol: key length exceeds the maximum"),
	} {
		err := checkResultError(sm.Result{Data: data})
		var tooLong *protocol.KeyTooLongError
		if err == nil || errors.As(err, &tooLong) {
			t.Errorf("%s: error = %T (%v), want the error of its kind", name, err, err)
		}
	}
}

// TestCheckResultError_EveryKind: each refusal kind the state machine encodes
// decodes to its own typed error, carrying the state machine's message, and
// every one reports that nothing was stored (go-qrdb#557). A kind added to
// protocol without a row in refusalErrors fails here rather than panicking on
// a nil map entry in production.
func TestCheckResultError_EveryKind(t *testing.T) {
	for _, tc := range []struct {
		kind  protocol.AppErrorKind
		check func(error) bool
	}{
		{protocol.AppErrorCapability, func(err error) bool { var e *CapabilityUnsupportedError; return errors.As(err, &e) }},
		{protocol.AppErrorInvalid, func(err error) bool { var e *CommandRejectedError; return errors.As(err, &e) }},
		{protocol.AppErrorConflict, func(err error) bool { var e *CommandConflictError; return errors.As(err, &e) }},
		{protocol.AppErrorUnavailable, func(err error) bool { var e *SubsystemClosedError; return errors.As(err, &e) }},
		{protocol.AppErrorFault, func(err error) bool { var e *ApplyFaultError; return errors.As(err, &e) }},
		{protocol.AppErrorCorrupt, func(err error) bool { var e *CommandCorruptError; return errors.As(err, &e) }},
	} {
		err := checkResultError(sm.Result{Data: protocol.EncodeAppError(tc.kind, "refused: reason")})
		if err == nil || !tc.check(err) {
			t.Errorf("kind %d decoded as %T (%v)", tc.kind, err, err)
			continue
		}
		if err.Error() != "service: refused: reason" {
			t.Errorf("kind %d: Error() = %q, want the state machine's message", tc.kind, err.Error())
		}
		if !errors.Is(err, ErrNotStored) {
			t.Errorf("kind %d: a refused command stored nothing and must say so", tc.kind)
		}
	}
	if len(refusalErrors) != 6 {
		t.Errorf("refusalErrors has %d rows; this test covers 6", len(refusalErrors))
	}
}

// TestCheckResultError_NonAppErrorData verifies that ordinary result payloads
// without the application-error prefix — notably the one-byte transaction
// success flag — are NOT misread as errors.
func TestCheckResultError_NonAppErrorData(t *testing.T) {
	for _, data := range [][]byte{nil, {}, {0x01}, {0x00}, []byte("plain text")} {
		if err := checkResultError(sm.Result{Data: data}); err != nil {
			t.Fatalf("Data %v must not be an error, got %v", data, err)
		}
	}
}

func TestCommandConflictError_IsErrConflict(t *testing.T) {
	conflict := &CommandConflictError{Message: "unique index taken"}
	for name, err := range map[string]error{
		"bare":        conflict,
		"not applied": &kvstore.NotAppliedError{Err: conflict},
	} {
		t.Run(name, func(t *testing.T) {
			if !dberrors.Is(err, dberrors.ErrConflict) {
				t.Fatalf("%v is not ErrConflict", err)
			}
			if !errors.Is(err, ErrNotStored) {
				t.Fatalf("%v lost ErrNotStored", err)
			}
			qe, ok := errors.AsType[*dberrors.QRDBError](err)
			if !ok || qe.Op != "service.command" {
				t.Fatalf("As QRDBError = %+v, want Op service.command", qe)
			}
			if inner, ok := errors.AsType[*CommandConflictError](qe); !ok || inner != conflict {
				t.Fatalf("QRDBError unwraps to %+v, want the conflict", inner)
			}
		})
	}
	if !errors.Is(&kvstore.NotAppliedError{Err: conflict}, kvstore.ErrNotApplied) {
		t.Fatal("NotAppliedError lost ErrNotApplied")
	}
}

func TestLeaderAddress_NamesTheLeaderOfEveryNotLeaderRefusal(t *testing.T) {
	cases := map[string]struct {
		err  error
		want string
	}{
		"not leader":                  {&NotLeaderError{ShardID: 1, LeaderID: 3, LeaderAddress: "node-3"}, "node-3"},
		"not leader, leader unknown":  {&NotLeaderError{ShardID: 1}, ""},
		"wrapped not leader":          {errors.Join(errors.New("remove"), &NotLeaderError{ShardID: 1, LeaderID: 2, LeaderAddress: "raft-2"}), "raft-2"},
		"admin credential not leader": {&AdminCredentialNotLeaderError{LeaderAddress: "raft-4"}, "raft-4"},
	}
	for name, tc := range cases {
		got, ok := LeaderAddress(tc.err)
		if !ok || got != tc.want {
			t.Errorf("%s: LeaderAddress = %q, %v; want %q, true", name, got, ok, tc.want)
		}
	}
}

func TestLeaderAddress_IgnoresEveryOtherError(t *testing.T) {
	for _, err := range []error{nil, ErrNotStored, &MemberNotObserverError{ShardID: 1, ReplicaID: 7}} {
		if addr, ok := LeaderAddress(err); ok {
			t.Errorf("LeaderAddress(%v) = %q, true; want not a not-leader refusal", err, addr)
		}
	}
}

// TestWriteGuardRefused_BinaryKeyRoundTripsThroughErrorInfo proves a guard
// key that is not UTF-8 crosses the wire as protobuf string metadata and
// decodes to the same key.
func TestWriteGuardRefused_BinaryKeyRoundTripsThroughErrorInfo(t *testing.T) {
	for _, key := range []string{"sqlite/db/writer", "\xff\x00sqlite/\xfe\x80", ""} {
		md := (&WriteGuardRefusedError{Key: key}).Metadata()
		for name, value := range md {
			if !utf8.ValidString(value) {
				t.Fatalf("metadata %q = %q is not UTF-8", name, value)
			}
		}
		raw, err := proto.Marshal(&errdetails.ErrorInfo{Reason: ReasonWriteGuardRefused, Metadata: md})
		if err != nil {
			t.Fatalf("marshal ErrorInfo for key %q: %v", key, err)
		}
		var info errdetails.ErrorInfo
		if err := proto.Unmarshal(raw, &info); err != nil {
			t.Fatalf("unmarshal ErrorInfo for key %q: %v", key, err)
		}
		if got := WriteGuardRefusedFromMetadata(info.GetMetadata()); got.Key != key {
			t.Fatalf("key %q decodes to %q", key, got.Key)
		}
	}
}

// TestErrorMessages_NonEmpty renders every typed error whose message no
// behavioural test reaches, so a message that dereferences a missing field
// panics here rather than in a caller's log line.
func TestErrorMessages_NonEmpty(t *testing.T) {
	cause := errors.New("cause")
	cases := map[string]error{
		"EncodeRequestError":                       &EncodeRequestError{Err: cause},
		"SubsystemNotConfiguredError":              &SubsystemNotConfiguredError{Subsystem: "vector"},
		"MemberNotObserverError":                   &MemberNotObserverError{ShardID: 1, ReplicaID: 2},
		"UnsupportedTransactionOpError":            &UnsupportedTransactionOpError{},
		"TransactionGetRangeEndError":              &TransactionGetRangeEndError{Key: []byte("k")},
		"TransactionCompareRangeEndError":          &TransactionCompareRangeEndError{Key: []byte("k")},
		"ImportArchiveExpandedTooLargeError":       &ImportArchiveExpandedTooLargeError{Max: 1},
		"ImportTooManyEntriesError":                &ImportTooManyEntriesError{Max: 1},
		"ImportTooManyRowsError":                   &ImportTooManyRowsError{Max: 1},
		"ImportProposalTooLargeError":              &ImportProposalTooLargeError{Max: 1},
		"TxnReadResultTooLargeError":               &TxnReadResultTooLargeError{Limit: 1, Read: 2},
		"nodeClosedError":                          &nodeClosedError{},
		"nilRequestError":                          &nilRequestError{},
		"ceremonyNotConfiguredError":               &ceremonyNotConfiguredError{},
		"SystemBarrierInitRefusedError":            &SystemBarrierInitRefusedError{},
		"InvalidRaftTopologyError":                 &InvalidRaftTopologyError{Database: "db", Mode: "m", Reason: "r"},
		"RaftDistributedUnavailableError":          &RaftDistributedUnavailableError{Database: "db"},
		"ReplicaFloorError":                        &ReplicaFloorError{Database: "db"},
		"NotDedicatedRaftDatabaseError":            &NotDedicatedRaftDatabaseError{Database: "db"},
		"ShardLeaderTimeoutError":                  &ShardLeaderTimeoutError{ShardID: 1},
		"DatabaseCreateTimeoutError":               &DatabaseCreateTimeoutError{Name: "db", Err: cause},
		"ImportSessionNotFoundError":               &ImportSessionNotFoundError{SessionID: "s"},
		"ImportSessionOwnerError":                  &ImportSessionOwnerError{SessionID: "s"},
		"ImportSequenceError":                      &ImportSequenceError{SessionID: "s", Got: 2, Want: 1},
		"ImportQuotaExceededError":                 &ImportQuotaExceededError{Kind: "bytes", Limit: 1},
		"ImportSessionCorruptError":                &ImportSessionCorruptError{SessionID: "s", Reason: "r"},
		"ClusterJoinRequestReviewUnsupportedError": &ClusterJoinRequestReviewUnsupportedError{},
		"MemberPromotionUnsupportedError":          &MemberPromotionUnsupportedError{},
		"ReplicatedAuditNotEntitledError":          &ReplicatedAuditNotEntitledError{},
		"AdminAlreadyBoundError":                   &AdminAlreadyBoundError{},
		"AdminRebindNoBinderError":                 &AdminRebindNoBinderError{},
		"AdminRebindLookupError":                   &AdminRebindLookupError{Cause: cause},
		"AdminRebindAdminNotFoundError":            &AdminRebindAdminNotFoundError{},
		"AdminRebindBindError":                     &AdminRebindBindError{Cause: cause},
		"SignCSRThrottledError":                    &SignCSRThrottledError{},
		"CollectionNotActiveError":                 &CollectionNotActiveError{},
		"CollectionStateConflictError":             &CollectionStateConflictError{},
		"CollectionDocumentsChangingError":         &CollectionDocumentsChangingError{},
		"CollectionDocumentConflictError":          &CollectionDocumentConflictError{},
		"HardConfinedImportGuardUnavailableError":  &HardConfinedImportGuardUnavailableError{},
		"MarkerContendedError":                     &MarkerContendedError{Key: "k"},
		"TenantNotFoundError":                      &TenantNotFoundError{},
		"DatabaseNotFoundError":                    &DatabaseNotFoundError{},
		"BarrierSealedError":                       &BarrierSealedError{},
		"IsolationBackendUnavailableError":         &IsolationBackendUnavailableError{},
		"SQLEmptyQueryError":                       &SQLEmptyQueryError{},
		"SQLEmptyDatabaseError":                    &SQLEmptyDatabaseError{},
		"SQLExecutionError":                        &SQLExecutionError{Query: "SELECT 1", Err: cause},
		"TableForeignKeyAlreadyExistsError":        &TableForeignKeyAlreadyExistsError{},
		"TableForeignKeyNotFoundError":             &TableForeignKeyNotFoundError{},
		"TableForeignKeyNoColumnsError":            &TableForeignKeyNoColumnsError{},
		"TableForeignKeyColumnNotFoundError":       &TableForeignKeyColumnNotFoundError{},
		"TableGenerationStaleError":                &TableGenerationStaleError{Database: "db", Name: "t", Expected: 1, Actual: 2},
		"ViewAlreadyExistsError":                   &ViewAlreadyExistsError{},
		"ViewNotFoundError":                        &ViewNotFoundError{},
		"ViewDefinitionEmptyError":                 &ViewDefinitionEmptyError{},
		"TableCheckAlreadyExistsError":             &TableCheckAlreadyExistsError{},
		"TableCheckNotFoundError":                  &TableCheckNotFoundError{},
		"notStoredError":                           &notStoredError{err: cause},
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			if err.Error() == "" {
				t.Fatalf("%s: Error() is empty", name)
			}
		})
	}
}

// TestErrorMessages_UnwrapCause pins that each wrapping error hands its
// cause to errors.Is.
func TestErrorMessages_UnwrapCause(t *testing.T) {
	cause := errors.New("cause")
	cases := map[string]error{
		"AdminRebindLookupError": &AdminRebindLookupError{Cause: cause},
		"AdminRebindBindError":   &AdminRebindBindError{Cause: cause},
		"SQLExecutionError":      &SQLExecutionError{Err: cause},
		"notStoredError":         &notStoredError{err: cause},
		"MarkerReleaseError":     &MarkerReleaseError{Key: "k", Err: cause, ReleaseErr: errors.New("release")},
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			if !errors.Is(err, cause) {
				t.Fatalf("%s: errors.Is(err, cause) = false", name)
			}
		})
	}
}

func TestTableEmptyDatabaseError(t *testing.T) {
	err := &TableEmptyDatabaseError{}
	assert.Equal(t, "service: database name must not be empty for table operation", err.Error())
}

func TestTableInvalidNameError(t *testing.T) {
	err := &TableInvalidNameError{Kind: "table", Name: "1bad", Reason: "must not start with a digit"}
	assert.Equal(t, `service: invalid table name "1bad": must not start with a digit`, err.Error())
}

func TestTableInvalidNameError_EmptyFields(t *testing.T) {
	err := &TableInvalidNameError{}
	assert.Equal(t, `service: invalid  name "": `, err.Error())
}

func TestTableAlreadyExistsError(t *testing.T) {
	err := &TableAlreadyExistsError{Database: "db", Name: "users"}
	assert.Equal(t, "service: table already exists: db/users", err.Error())
}

func TestTableNotFoundError(t *testing.T) {
	err := &TableNotFoundError{Database: "db", Name: "users"}
	assert.Equal(t, "service: table not found: db/users", err.Error())
}

func TestTableNoColumnsError(t *testing.T) {
	err := &TableNoColumnsError{}
	assert.Equal(t, "service: table must declare at least one column", err.Error())
}

func TestTableDuplicateColumnError(t *testing.T) {
	err := &TableDuplicateColumnError{Column: "id"}
	assert.Equal(t, "service: duplicate column: id", err.Error())
}

func TestTableColumnNotFoundError(t *testing.T) {
	err := &TableColumnNotFoundError{Column: "missing"}
	assert.Equal(t, "service: column not found: missing", err.Error())
}

func TestTableMultipleAutoIncrementError(t *testing.T) {
	err := &TableMultipleAutoIncrementError{}
	assert.Equal(t, "service: at most one column may be AUTO_INCREMENT", err.Error())
}

func TestTablePrimaryKeyColumnNotFoundError(t *testing.T) {
	err := &TablePrimaryKeyColumnNotFoundError{Column: "id"}
	assert.Equal(t, "service: primary key references unknown column: id", err.Error())
}

func TestTableUnsupportedColumnTypeError(t *testing.T) {
	err := &TableUnsupportedColumnTypeError{Column: "x", Type: "FROBNICATE"}
	assert.Equal(t, "service: column x has unsupported type: FROBNICATE", err.Error())
}

func TestTableIndexNoColumnsError(t *testing.T) {
	err := &TableIndexNoColumnsError{Index: "idx_x"}
	assert.Equal(t, "service: index idx_x must name at least one column", err.Error())
}

func TestTableIndexColumnNotFoundError(t *testing.T) {
	err := &TableIndexColumnNotFoundError{Index: "idx_x", Column: "missing"}
	assert.Equal(t, "service: index idx_x references unknown column: missing", err.Error())
}

func TestTableIndexAlreadyExistsError(t *testing.T) {
	err := &TableIndexAlreadyExistsError{Database: "db", Table: "t", Index: "idx_x"}
	assert.Equal(t, "service: index already exists: db/t/idx_x", err.Error())
}

func TestTableIndexNotFoundError(t *testing.T) {
	err := &TableIndexNotFoundError{Database: "db", Table: "t", Index: "idx_x"}
	assert.Equal(t, "service: index not found: db/t/idx_x", err.Error())
}

func TestTableNoChangesError(t *testing.T) {
	err := &TableNoChangesError{}
	assert.Equal(t, "service: alter table request must contain at least one change", err.Error())
}

func TestTableUnsupportedAlterActionError(t *testing.T) {
	err := &TableUnsupportedAlterActionError{Action: "frobnicate_column"}
	assert.Equal(t, "service: unsupported alter table action: frobnicate_column", err.Error())
}

func TestTableStaleRevisionError(t *testing.T) {
	err := &TableStaleRevisionError{Database: "db", Name: "t", Expected: 3, Actual: 7}
	assert.Equal(t, "service: table db/t expected revision 3 but current revision is 7", err.Error())
}

func TestTableRewriteRequiredError(t *testing.T) {
	err := &TableRewriteRequiredError{Database: "db", Name: "t"}
	assert.Equal(t, "service: table db/t: requested change requires a row rewrite, which has been journaled but not yet executed", err.Error())
}

func TestTableRewriteInProgressError(t *testing.T) {
	err := &TableRewriteInProgressError{Database: "db", Name: "t"}
	assert.Equal(t, "service: table db/t: rewrite in progress", err.Error())
}

func TestTableNoRewriteInProgressError(t *testing.T) {
	err := &TableNoRewriteInProgressError{Database: "db", Name: "t"}
	assert.Equal(t, "service: table db/t: no rewrite in progress", err.Error())
}

func TestTableRewriteTargetMissingError(t *testing.T) {
	err := &TableRewriteTargetMissingError{Database: "db", Name: "t"}
	assert.Equal(t, "service: table db/t: rewrite journal has no target definition", err.Error())
}

func TestTableDDLConflictError(t *testing.T) {
	inner := &TransactionConflictError{Key: "__sys:tables/db/t"}
	err := &TableDDLConflictError{Database: "db", Name: "t", Err: inner}
	assert.Contains(t, err.Error(), "service: table db/t: DDL conflict")
	assert.Contains(t, err.Error(), inner.Error())
}

func TestTableDDLConflictError_Unwrap(t *testing.T) {
	inner := &TransactionConflictError{Key: "k"}
	err := &TableDDLConflictError{Database: "db", Name: "t", Err: inner}
	assert.Equal(t, inner, errors.Unwrap(err))

	var conflict *TransactionConflictError
	assert.True(t, errors.As(error(err), &conflict))
	assert.Same(t, inner, conflict)
}

func TestTableMetadataError(t *testing.T) {
	cause := errors.New("disk full")
	err := &TableMetadataError{Op: "marshal", Err: cause}
	assert.Equal(t, "service: table metadata marshal failed: disk full", err.Error())
}

func TestTableMetadataError_Unwrap(t *testing.T) {
	cause := errors.New("boom")
	err := &TableMetadataError{Op: "list", Err: cause}
	assert.True(t, errors.Is(err, cause))
}

func TestSequenceEmptyDatabaseError(t *testing.T) {
	err := &SequenceEmptyDatabaseError{}
	assert.Equal(t, "service: database name must not be empty for sequence operation", err.Error())
}

func TestSequenceEmptyNameError(t *testing.T) {
	err := &SequenceEmptyNameError{}
	assert.Equal(t, "service: sequence name must not be empty", err.Error())
}

func TestSequenceInvalidCountError(t *testing.T) {
	err := &SequenceInvalidCountError{}
	assert.Equal(t, "service: sequence allocation count must be greater than zero", err.Error())
}

func TestSequenceConflictError(t *testing.T) {
	err := &SequenceConflictError{Database: "db", Name: "__tableid"}
	assert.Equal(t, "service: sequence db/__tableid: too many concurrent modifications", err.Error())
}

// causeOnlyError exposes its wrapped error through Cause() alone, as
// go-mysql-server's error kinds (sql.ErrLockDeadlock) do.
type causeOnlyError struct{ cause error }

func (e *causeOnlyError) Error() string { return "wrapped: " + e.cause.Error() }
func (e *causeOnlyError) Cause() error  { return e.cause }

// wrappingError exposes its wrapped error through Unwrap.
type wrappingError struct{ err error }

func (e *wrappingError) Error() string { return e.err.Error() }
func (e *wrappingError) Unwrap() error { return e.err }

// TestIsTableResolutionStale recognizes both stale-resolution errors
// however they arrive: bare, behind Unwrap, behind Cause() (the SQL
// engine's serialization failure), or behind a mix of both.
func TestIsTableResolutionStale(t *testing.T) {
	generation := &TableGenerationStaleError{Database: "db", Name: "t", Expected: 0, Actual: 1}
	definition := &TableDefinitionStaleError{Database: "db", Name: "t", Reason: "index idx was dropped"}
	cases := map[string]struct {
		err  error
		want bool
	}{
		"nil":                              {nil, false},
		"unrelated":                        {errors.New("boom"), false},
		"unrelated behind a cause":         {&causeOnlyError{cause: errors.New("boom")}, false},
		"generation":                       {generation, true},
		"definition":                       {definition, true},
		"generation behind unwrap":         {&wrappingError{err: generation}, true},
		"definition behind a cause":        {&causeOnlyError{cause: definition}, true},
		"cause behind unwrap":              {&wrappingError{err: &causeOnlyError{cause: generation}}, true},
		"unwrap behind a cause":            {&causeOnlyError{cause: &wrappingError{err: definition}}, true},
		"layout refusal is not stale":      {&TableLayoutUnsupportedError{Database: "db", Name: "t"}, false},
		"rewrite in progress is not stale": {&TableRewriteInProgressError{Database: "db", Name: "t"}, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsTableResolutionStale(tc.err))
		})
	}
}

// selfCausingError is a Cause() cycle, which the walk must survive.
type selfCausingError struct{}

func (e *selfCausingError) Error() string { return "cycle" }
func (e *selfCausingError) Cause() error  { return e }

func TestIsTableResolutionStale_CauseCycleTerminates(t *testing.T) {
	assert.False(t, IsTableResolutionStale(&selfCausingError{}))
}

func TestLogFeatureNotActiveError_NamesTenantAndShard(t *testing.T) {
	msg := (&LogFeatureNotActiveError{TenantID: "acme", ShardID: 7, Feature: featuregate.VerifiableLog}).Error()
	for _, want := range []string{`"acme"`, "shard 7", "verifiable-log on"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}
}

func TestLogFeatureNotActiveError_NamesKeyFeature(t *testing.T) {
	msg := (&LogFeatureNotActiveError{TenantID: "acme", ShardID: 7, Feature: featuregate.VerifiableLogKeys}).Error()
	for _, want := range []string{`"acme"`, "shard 7", "verifiable-log-keys on"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}
}

func TestBarrierStoreUnavailableError_NamesTheStore(t *testing.T) {
	msg := (&BarrierStoreUnavailableError{TenantID: "vault"}).Error()
	for _, want := range []string{`"vault"`, "barrier tenant", "not reachable"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}
}

func TestLogFeatureNotActiveError_SystemTenant(t *testing.T) {
	msg := (&LogFeatureNotActiveError{}).Error()
	if !strings.Contains(msg, `""`) || !strings.Contains(msg, "shard 0") {
		t.Errorf("Error() = %q, want the empty tenant and shard 0 named", msg)
	}
}
