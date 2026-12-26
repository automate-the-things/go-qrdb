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

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// handleIndexCreate decodes an IndexCreate command and delegates to the
// configured IndexManager. Returns the Raft revision on success.
func (r *RegularStateMachine) handleIndexCreate(payload []byte, revision uint64) (sm.Result, error) {
	if r.indexManager == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "index"}
	}

	name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "index create: " + err.Error()}
	}

	if err := r.indexManager.CreateIndex(name, fieldName, opts); err != nil {
		return indexManagerFailure("index-create", err)
	}

	return sm.Result{Value: revision}, nil
}

// handleIndexDrop decodes an IndexDrop command and delegates to the
// configured IndexManager. Returns the Raft revision on success.
func (r *RegularStateMachine) handleIndexDrop(payload []byte, revision uint64) (sm.Result, error) {
	if r.indexManager == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "index"}
	}

	name, dropOpts, err := protocol.DecodeIndexDropOpts(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "index drop: " + err.Error()}
	}

	if err := r.indexManager.DropIndex(name, dropOpts); err != nil {
		return indexManagerFailure("index-drop", err)
	}

	return sm.Result{Value: revision}, nil
}

// lookupIndex handles read-only index queries during Lookup. It returns
// the query result and true if the query type was recognized, or
// (nil, false, nil) if the query is not an index query.
func (r *RegularStateMachine) lookupIndex(query interface{}) (interface{}, bool, error) {
	switch q := query.(type) {
	case index.IndexQueryRequest:
		if r.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := r.indexManager.Query(q.IndexName, q.Value)
		return result, true, err

	case index.IndexScanRequest:
		if r.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := r.indexManager.Scan(q.IndexName, q.Start, q.End)
		return result, true, err

	case index.IndexPageRequest:
		if r.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		return nil, true, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: indexPageUnsupportedReason}

	case index.IndexListRequest:
		if r.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := r.indexManager.List()
		return result, true, err

	default:
		return nil, false, nil
	}
}
