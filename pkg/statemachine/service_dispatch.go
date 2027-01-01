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
	"fmt"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// FastStateMachine, KVStateMachine and RegularStateMachine hand the index,
// MVCC, lease and time-series commands and queries to an injected service.
// The functions below do that for all of them: each takes the service the
// state machine was given, and answers *ServiceNotConfiguredError when it was
// given none.

// ---------------------------------------------------------------------------
// Index commands and queries
// ---------------------------------------------------------------------------

// applyIndexCreate decodes an IndexCreate command and delegates to the
// configured IndexManager. Returns the Raft revision on success.
func applyIndexCreate(im IndexManager, payload []byte, revision uint64) (sm.Result, error) {
	if im == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "index"}
	}

	name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "index create: " + err.Error()}
	}

	if createErr := im.CreateIndex(name, fieldName, opts); createErr != nil {
		return indexManagerFailure("index-create", createErr)
	}

	return sm.Result{Value: revision}, nil
}

// applyIndexDrop decodes an IndexDrop command and delegates to the
// configured IndexManager. Returns the Raft revision on success.
func applyIndexDrop(im IndexManager, payload []byte, revision uint64) (sm.Result, error) {
	if im == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "index"}
	}

	name, dropOpts, err := protocol.DecodeIndexDropOpts(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "index drop: " + err.Error()}
	}

	if dropErr := im.DropIndex(name, dropOpts); dropErr != nil {
		return indexManagerFailure("index-drop", dropErr)
	}

	return sm.Result{Value: revision}, nil
}

// indexPageUnsupportedReason is why the state machines of this package refuse
// an index page: IndexManager has no bounded read, and answering a page from
// its Scan would read every match (SPEC row index-paging).
const indexPageUnsupportedReason = "this state machine has no bounded index read"

// refuseIndexPage returns the refusal of a page of the named index:
// *index.NotFoundError when the manager's catalog does not hold it,
// *index.PageUnsupportedError when it does, and the catalog's own error when
// it cannot be read. A dropped or misspelled index is never reported as one
// that exists and cannot be paged.
func refuseIndexPage(im IndexManager, name string) error {
	listed, err := im.List()
	if err != nil {
		return err
	}
	for _, entry := range listed {
		have, ok := entry.(string)
		if !ok {
			return &IncompleteDataError{Reason: fmt.Sprintf("index catalog entry is a %T, not an index name", entry)}
		}
		if have == name {
			return &index.PageUnsupportedError{IndexName: name, Reason: indexPageUnsupportedReason}
		}
	}
	return &index.NotFoundError{Name: name}
}

// queryIndex handles read-only index queries during Lookup. It returns
// the query result and true if the query type was recognized, or
// (nil, false) if the query is not an index query.
func queryIndex(im IndexManager, query interface{}) (interface{}, bool, error) {
	switch q := query.(type) {
	case index.IndexQueryRequest:
		if im == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := im.Query(q.IndexName, q.Value)
		return result, true, err

	case index.IndexScanRequest:
		if im == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := im.Scan(q.IndexName, q.Start, q.End)
		return result, true, err

	case index.IndexPageRequest:
		if im == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		return nil, true, refuseIndexPage(im, q.IndexName)

	case index.IndexListRequest:
		if im == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := im.List()
		return result, true, err

	default:
		return nil, false, nil
	}
}

// ---------------------------------------------------------------------------
// MVCC commands and queries
// ---------------------------------------------------------------------------

// applyMVCCPut decodes an MVCC Put command and delegates to the configured
// MVCCStore. Returns the Raft revision as the result value.
//
// Payload format: [keyLen:2 LE][key][leaseID:8 LE][value].
func applyMVCCPut(store MVCCStore, payload []byte, revision uint64) (sm.Result, error) {
	if store == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	key, value, leaseID, err := protocol.DecodeMVCCPut(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "mvcc put: " + err.Error()}
	}

	if _, putErr := store.Put(key, value, leaseID, revision); putErr != nil {
		return sm.Result{}, &StorageError{Op: "mvcc-put", Inner: putErr}
	}

	return sm.Result{Value: revision}, nil
}

// applyMVCCDelete decodes an MVCC Delete command and delegates to the
// configured MVCCStore. Returns the Raft revision as the result value.
//
// Payload format: [keyLen:2 LE][key].
func applyMVCCDelete(store MVCCStore, payload []byte, revision uint64) (sm.Result, error) {
	if store == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	key, err := protocol.DecodeMVCCDelete(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "mvcc delete: " + err.Error()}
	}

	if _, deleteErr := store.Delete(key, revision); deleteErr != nil {
		return sm.Result{}, &StorageError{Op: "mvcc-delete", Inner: deleteErr}
	}

	return sm.Result{Value: revision}, nil
}

// applyMVCCRange decodes an MVCC Range command and delegates to the
// configured MVCCStore. The actual range results are served through Lookup;
// the Update path ensures linearizability. Returns the Raft revision as the
// result value.
//
// Payload format: [startLen:2 LE][start][endLen:2 LE][end][revision:8 LE][limit:8 LE][flags:1].
func applyMVCCRange(store MVCCStore, payload []byte, revision uint64) (sm.Result, error) {
	if store == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "mvcc"}
	}

	p, err := protocol.DecodeMVCCRange(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "mvcc range: " + err.Error()}
	}

	if _, _, rangeErr := store.Range(p.Start, p.End, p.Revision, p.Limit, p.CountOnly, p.KeysOnly); rangeErr != nil {
		return sm.Result{}, &StorageError{Op: "mvcc-range", Inner: rangeErr}
	}

	return sm.Result{Value: revision}, nil
}

// queryMVCC handles MVCC-related read queries dispatched from Lookup. It
// returns:
//   - (result, true, nil) when the query was a recognized MVCC type
//   - (nil, true, err) when recognized but an error occurred
//   - (nil, false, nil) when the query is not an MVCC type
func queryMVCC(store MVCCStore, query interface{}) (interface{}, bool, error) {
	switch q := query.(type) {
	case MVCCGetQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := store.Range(q.Key, nil, 0, 1, false, false)
		return result, true, err

	case *MVCCGetQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := store.Range(q.Key, nil, 0, 1, false, false)
		return result, true, err

	case MVCCGetAtRevisionQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := store.Range(q.Key, nil, q.Revision, 1, false, false)
		return result, true, err

	case *MVCCGetAtRevisionQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := store.Range(q.Key, nil, q.Revision, 1, false, false)
		return result, true, err

	case MVCCRangeQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := store.Range(q.Start, q.End, q.Revision, q.Limit, q.CountOnly, q.KeysOnly)
		return result, true, err

	case *MVCCRangeQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, _, err := store.Range(q.Start, q.End, q.Revision, q.Limit, q.CountOnly, q.KeysOnly)
		return result, true, err

	case MVCCRevisionQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		_, rev, err := store.Range(nil, nil, 0, 0, true, false)
		return rev, true, err

	case *MVCCRevisionQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		_, rev, err := store.Range(nil, nil, 0, 0, true, false)
		return rev, true, err

	case MVCCScanChangesQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, err := store.ScanChanges(q.StartRevision, q.EndRevision, q.Prefix, q.Limit)
		return result, true, err

	case *MVCCScanChangesQuery:
		if store == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		result, err := store.ScanChanges(q.StartRevision, q.EndRevision, q.Prefix, q.Limit)
		return result, true, err

	default:
		return nil, false, nil
	}
}

// ---------------------------------------------------------------------------
// Lease commands and queries
// ---------------------------------------------------------------------------

// applyLeaseGrant decodes a Lease Grant command and delegates to the
// configured LeaseManager. Returns the assigned lease ID as the result
// value.
//
// Payload format: [ttl:8 LE].
func applyLeaseGrant(lm LeaseManager, payload []byte) (sm.Result, error) {
	if lm == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "lease"}
	}

	ttl, err := protocol.DecodeLeaseGrant(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "lease grant: " + err.Error()}
	}

	leaseID, _, grantErr := lm.Grant(ttl)
	if grantErr != nil {
		return sm.Result{}, grantErr
	}

	return sm.Result{Value: uint64(leaseID)}, nil
}

// applyLeaseRevoke decodes a Lease Revoke command and delegates to the
// configured LeaseManager. Returns the current revision as the result
// value.
//
// Payload format: [leaseID:8 LE].
func applyLeaseRevoke(lm LeaseManager, payload []byte, revision uint64) (sm.Result, error) {
	if lm == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "lease"}
	}

	leaseID, err := protocol.DecodeLeaseRevoke(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "lease revoke: " + err.Error()}
	}

	if revokeErr := lm.Revoke(leaseID); revokeErr != nil {
		return sm.Result{}, revokeErr
	}

	return sm.Result{Value: revision}, nil
}

// applyLeaseKeepAlive decodes a Lease KeepAlive command and delegates
// to the configured LeaseManager. Returns the current revision as the
// result value.
//
// Payload format: [leaseID:8 LE].
func applyLeaseKeepAlive(lm LeaseManager, payload []byte, revision uint64) (sm.Result, error) {
	if lm == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "lease"}
	}

	leaseID, err := protocol.DecodeLeaseKeepAlive(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "lease keep-alive: " + err.Error()}
	}

	if _, keepAliveErr := lm.KeepAlive(leaseID); keepAliveErr != nil {
		return sm.Result{}, keepAliveErr
	}

	return sm.Result{Value: revision}, nil
}

// queryLease handles lease-related read queries. It returns:
//   - (result, true) when the query was a recognized lease type
//   - (nil, false) when the query is not a lease type
func queryLease(lm LeaseManager, query interface{}) (interface{}, bool, error) {
	switch q := query.(type) {
	case *lease.LeaseTimeToLiveQuery:
		if lm == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "lease"}
		}
		result, err := lm.TimeToLive(q.ID)
		return result, true, err

	case lease.LeaseTimeToLiveQuery:
		if lm == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "lease"}
		}
		result, err := lm.TimeToLive(q.ID)
		return result, true, err

	case *lease.LeaseKeepAliveQuery, lease.LeaseKeepAliveQuery,
		*lease.LeaseCheckpointNowQuery, lease.LeaseCheckpointNowQuery:
		// This state machine delegates leases to its LeaseManager and keeps no
		// in-memory deadline to renew or checkpoint, so it is never the lease
		// primary: the caller renews through the log, and has nothing to
		// checkpoint.
		return nil, true, &lease.NotPrimaryError{}

	case *lease.LeasesQuery:
		if lm == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "lease"}
		}
		result, err := lm.Leases()
		return result, true, err

	case lease.LeasesQuery:
		if lm == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "lease"}
		}
		result, err := lm.Leases()
		return result, true, err

	default:
		return nil, false, nil
	}
}

// ---------------------------------------------------------------------------
// Time-series commands and queries
// ---------------------------------------------------------------------------

// applyTSWrite decodes a Time-Series Write command and delegates to the
// configured TimeSeriesStore. Returns the Raft revision on success.
//
// Payload format: [metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...].
func applyTSWrite(ts TimeSeriesStore, payload []byte, revision uint64) (sm.Result, error) {
	if ts == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "timeseries"}
	}

	p, err := protocol.DecodeTSWrite(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "ts write: " + err.Error()}
	}

	if refusal, refused, capErr := tsMetricCapRefusal(ts, []string{p.Metric}, p.MaxMetrics); capErr != nil || refused {
		return refusal, capErr
	}

	if writeErr := ts.WriteDataPoint(p.Metric, p.Timestamp, p.Value, p.Tags); writeErr != nil {
		return sm.Result{}, &StorageError{Op: "ts-write", Inner: writeErr}
	}

	return sm.Result{Value: revision}, nil
}

// applyTSWriteBatch decodes a Time-Series WriteBatch command and delegates
// to the configured TimeSeriesStore. Returns the Raft revision on success.
//
// Payload format: [pointCount:2 LE][points...].
func applyTSWriteBatch(ts TimeSeriesStore, payload []byte, revision uint64) (sm.Result, error) {
	if ts == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "timeseries"}
	}

	params, maxMetrics, err := protocol.DecodeTSWriteBatch(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "ts write batch: " + err.Error()}
	}
	if refusal, refused, capErr := tsMetricCapRefusal(ts, tsBatchMetrics(params), maxMetrics); capErr != nil || refused {
		return refusal, capErr
	}

	points := make([]TSDataPoint, len(params))
	for i, p := range params {
		points[i] = TSDataPoint{
			Metric:    p.Metric,
			Timestamp: p.Timestamp,
			Value:     p.Value,
			Tags:      p.Tags,
		}
	}

	if writeErr := ts.WriteDataPoints(points); writeErr != nil {
		return sm.Result{}, &StorageError{Op: "ts-write-batch", Inner: writeErr}
	}

	return sm.Result{Value: revision}, nil
}

// applyTSWritePoint decodes a Time-Series WritePoint command and delegates
// to the configured TimeSeriesStore. The wire format is identical to
// TSWrite; only the op code differs so the state machine can apply
// validation before persisting.
//
// Payload format: [metricLen:2 LE][metric][timestamp:8 LE][value:8 LE float64][tagCount:2 LE][tags...].
func applyTSWritePoint(ts TimeSeriesStore, payload []byte, revision uint64) (sm.Result, error) {
	if ts == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "timeseries"}
	}

	p, err := protocol.DecodeTSWrite(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "ts write point: " + err.Error()}
	}

	if refusal, refused, capErr := tsMetricCapRefusal(ts, []string{p.Metric}, p.MaxMetrics); capErr != nil || refused {
		return refusal, capErr
	}

	if writeErr := ts.WriteDataPoint(p.Metric, p.Timestamp, p.Value, p.Tags); writeErr != nil {
		return sm.Result{}, &StorageError{Op: "ts-write-point", Inner: writeErr}
	}

	return sm.Result{Value: revision}, nil
}

// applyTSDeleteSeries decodes a Time-Series DeleteSeries command and
// delegates to the configured TimeSeriesStore. Returns the Raft revision
// on success.
//
// Payload format: [metricLen:2 LE][metric][startNs:8 LE][endNs:8 LE][tagCount:2 LE][tags...].
func applyTSDeleteSeries(ts TimeSeriesStore, payload []byte, revision uint64) (sm.Result, error) {
	if ts == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "timeseries"}
	}

	p, err := protocol.DecodeTSDeleteSeries(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "ts delete series: " + err.Error()}
	}

	if delErr := ts.DeleteSeries(p.Metric, p.StartNs, p.EndNs, p.Tags); delErr != nil {
		return sm.Result{}, &StorageError{Op: "ts-delete-series", Inner: delErr}
	}

	return sm.Result{Value: revision}, nil
}

// applyTSSetRetention decodes a Time-Series SetRetention command and
// delegates to the configured TimeSeriesStore. Returns the Raft revision
// on success.
//
// Payload format: [metricLen:2 LE][metric][durationNs:8 LE][resolutionNs:8 LE][aggregation:1].
func applyTSSetRetention(ts TimeSeriesStore, payload []byte, revision uint64) (sm.Result, error) {
	if ts == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "timeseries"}
	}

	p, err := protocol.DecodeTSSetRetention(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "ts set retention: " + err.Error()}
	}

	if retErr := ts.SetRetentionPolicy(p.Metric, p.DurationNs, p.ResolutionNs, p.Aggregation); retErr != nil {
		return sm.Result{}, &StorageError{Op: "ts-set-retention", Inner: retErr}
	}

	return sm.Result{Value: revision}, nil
}

// queryTimeSeries handles time-series read queries during Lookup. It
// returns the query result and true if the query type was recognized, or
// (nil, false, nil) if the query is not a time-series type.
func queryTimeSeries(ts TimeSeriesStore, query interface{}) (interface{}, bool, error) {
	switch q := query.(type) {
	// --- TSQueryRequest (struct) ---
	case timeseries.TSQueryRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.QueryRange(q.Metric, q.Start.UnixNano(), q.End.UnixNano())
		return result, true, err

	// --- TSQueryRequest (pointer) ---
	case *timeseries.TSQueryRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.QueryRange(q.Metric, q.Start.UnixNano(), q.End.UnixNano())
		return result, true, err

	// --- TSAggregateRequest (struct) ---
	case timeseries.TSAggregateRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.QueryAggregate(q.Metric, q.Start.UnixNano(), q.End.UnixNano(), byte(q.Func), q.Interval.Nanoseconds())
		return result, true, err

	// --- TSAggregateRequest (pointer) ---
	case *timeseries.TSAggregateRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.QueryAggregate(q.Metric, q.Start.UnixNano(), q.End.UnixNano(), byte(q.Func), q.Interval.Nanoseconds())
		return result, true, err

	// --- TSRichQueryRequest (struct) ---
	case timeseries.TSRichQueryRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.QueryRich(q.Request)
		return result, true, err

	// --- TSRichQueryRequest (pointer) ---
	case *timeseries.TSRichQueryRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.QueryRich(q.Request)
		return result, true, err

	// --- TSGetRetentionRequest (struct) ---
	case timeseries.TSGetRetentionRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.GetRetentionPolicy(q.Metric)
		return result, true, err

	// --- TSGetRetentionRequest (pointer) ---
	case *timeseries.TSGetRetentionRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.GetRetentionPolicy(q.Metric)
		return result, true, err

	// --- TSListMetricsRequest (struct) ---
	case timeseries.TSListMetricsRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.ListMetrics(q.Prefix, q.Limit)
		return result, true, err

	// --- TSListMetricsRequest (pointer) ---
	case *timeseries.TSListMetricsRequest:
		if ts == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		result, err := ts.ListMetrics(q.Prefix, q.Limit)
		return result, true, err

	default:
		return nil, false, nil
	}
}
