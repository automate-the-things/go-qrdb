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

package statemachine

import (
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// ---------------------------------------------------------------------------
// MVCC write handlers (called after Raft consensus via Update)
// ---------------------------------------------------------------------------

// handleMVCCPut decodes an MVCC Put command and delegates to the configured
// MVCCStore. Returns the Raft revision as the result value.
//
// Payload format: [keyLen:2 LE][key][leaseID:8 LE][value].
func (f *FastStateMachine) handleMVCCPut(payload []byte, revision uint64) (sm.Result, error) {
	if f.mvccStore == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	key, value, leaseID, err := protocol.DecodeMVCCPut(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "mvcc put: " + err.Error()}
	}

	if _, putErr := f.mvccStore.Put(key, value, leaseID, revision); putErr != nil {
		return sm.Result{}, &StorageError{Op: "mvcc-put", Inner: putErr}
	}

	return sm.Result{Value: revision}, nil
}

// handleMVCCDelete decodes an MVCC Delete command and delegates to the
// configured MVCCStore. Returns the Raft revision as the result value.
//
// Payload format: [keyLen:2 LE][key].
func (f *FastStateMachine) handleMVCCDelete(payload []byte, revision uint64) (sm.Result, error) {
	if f.mvccStore == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	key, err := protocol.DecodeMVCCDelete(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "mvcc delete: " + err.Error()}
	}

	if _, deleteErr := f.mvccStore.Delete(key, revision); deleteErr != nil {
		return sm.Result{}, &StorageError{Op: "mvcc-delete", Inner: deleteErr}
	}

	return sm.Result{Value: revision}, nil
}

// handleMVCCRange decodes an MVCC Range command and delegates to the
// configured MVCCStore. The actual range results are served through Lookup;
// the Update path ensures linearizability. Returns the Raft revision as the
// result value.
//
// Payload format: [startLen:2 LE][start][endLen:2 LE][end][revision:8 LE][limit:8 LE][flags:1].
func (f *FastStateMachine) handleMVCCRange(payload []byte, revision uint64) (sm.Result, error) {
	if f.mvccStore == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	p, err := protocol.DecodeMVCCRange(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "mvcc range: " + err.Error()}
	}

	if _, _, rangeErr := f.mvccStore.Range(p.Start, p.End, p.Revision, p.Limit, p.CountOnly, p.KeysOnly); rangeErr != nil {
		return sm.Result{}, &StorageError{Op: "mvcc-range", Inner: rangeErr}
	}

	return sm.Result{Value: revision}, nil
}

// handleTransaction decodes a Transaction command, converts the decoded
// wire types to statemachine-level types, and delegates to the configured
// MVCCStore. Returns the transaction revision as the result value and
// encodes the succeeded flag into Result.Data.
//
// Payload format: [compareCount:2 LE][compares...][successCount:2 LE][successOps...][failureCount:2 LE][failureOps...].
func (f *FastStateMachine) handleTransaction(payload []byte, _ uint64) (sm.Result, error) {
	if f.mvccStore == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	txn, err := protocol.DecodeTransaction(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "transaction: " + err.Error()}
	}

	// Convert decoded compares to statemachine MVCCCompare.
	compares := make([]MVCCCompare, len(txn.Compares))
	for i, c := range txn.Compares {
		compares[i] = MVCCCompare{
			Key:            c.Key,
			Target:         c.Target,
			Result:         c.Result,
			Value:          c.Value,
			Version:        c.Version,
			CreateRevision: c.CreateRevision,
			ModRevision:    c.ModRevision,
		}
	}

	// Convert decoded success operations to statemachine MVCCOp.
	successOps := make([]MVCCOp, len(txn.SuccessOps))
	for i, op := range txn.SuccessOps {
		successOps[i] = MVCCOp{
			Type:     op.Type,
			Key:      op.Key,
			Value:    op.Value,
			RangeEnd: op.RangeEnd,
			LeaseID:  op.LeaseID,
		}
	}

	// Convert decoded failure operations to statemachine MVCCOp.
	failureOps := make([]MVCCOp, len(txn.FailureOps))
	for i, op := range txn.FailureOps {
		failureOps[i] = MVCCOp{
			Type:     op.Type,
			Key:      op.Key,
			Value:    op.Value,
			RangeEnd: op.RangeEnd,
			LeaseID:  op.LeaseID,
		}
	}

	succeeded, txnRevision, _, txnErr := f.mvccStore.Transaction(compares, successOps, failureOps)
	if txnErr != nil {
		return sm.Result{}, &StorageError{Op: "transaction", Inner: txnErr}
	}

	// Encode succeeded flag into Result.Data so callers can distinguish
	// success vs failure branch execution.
	var data []byte
	if succeeded {
		data = []byte{1}
	} else {
		data = []byte{0}
	}

	return sm.Result{Value: uint64(txnRevision), Data: data}, nil
}

// ---------------------------------------------------------------------------
// MVCC read handlers (called from Lookup without Raft consensus)
// ---------------------------------------------------------------------------

// lookupMVCC handles MVCC-related read queries dispatched from Lookup. It
// returns:
//   - (result, true, nil) when the query was a recognized MVCC type
//   - (nil, true, err) when recognized but an error occurred
//   - (nil, false, nil) when the query is not an MVCC type
func (f *FastStateMachine) lookupMVCC(query interface{}) (interface{}, bool, error) {
	switch q := query.(type) {
	case MVCCGetQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := f.mvccStore.Range(q.Key, nil, 0, 1, false, false)
		return result, true, err

	case *MVCCGetQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := f.mvccStore.Range(q.Key, nil, 0, 1, false, false)
		return result, true, err

	case MVCCGetAtRevisionQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := f.mvccStore.Range(q.Key, nil, q.Revision, 1, false, false)
		return result, true, err

	case *MVCCGetAtRevisionQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := f.mvccStore.Range(q.Key, nil, q.Revision, 1, false, false)
		return result, true, err

	case MVCCRangeQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := f.mvccStore.Range(q.Start, q.End, q.Revision, q.Limit, q.CountOnly, q.KeysOnly)
		return result, true, err

	case *MVCCRangeQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := f.mvccStore.Range(q.Start, q.End, q.Revision, q.Limit, q.CountOnly, q.KeysOnly)
		return result, true, err

	case MVCCRevisionQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		_, rev, err := f.mvccStore.Range(nil, nil, 0, 0, true, false)
		return rev, true, err

	case *MVCCRevisionQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		_, rev, err := f.mvccStore.Range(nil, nil, 0, 0, true, false)
		return rev, true, err

	case MVCCScanChangesQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, err := f.mvccStore.ScanChanges(q.StartRevision, q.EndRevision, q.Prefix, q.Limit)
		return result, true, err

	case *MVCCScanChangesQuery:
		if f.mvccStore == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, err := f.mvccStore.ScanChanges(q.StartRevision, q.EndRevision, q.Prefix, q.Limit)
		return result, true, err

	default:
		return nil, false, nil
	}
}
