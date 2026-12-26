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
func (f *FastStateMachine) handleIndexCreate(payload []byte, revision uint64) (sm.Result, error) {
	if f.indexManager == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "index"}
	}

	name, fieldName, opts, err := protocol.DecodeIndexCreateOpts(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "index create: " + err.Error()}
	}

	if err := f.indexManager.CreateIndex(name, fieldName, opts); err != nil {
		return indexManagerFailure("index-create", err)
	}

	return sm.Result{Value: revision}, nil
}

// handleIndexDrop decodes an IndexDrop command and delegates to the
// configured IndexManager. Returns the Raft revision on success.
func (f *FastStateMachine) handleIndexDrop(payload []byte, revision uint64) (sm.Result, error) {
	if f.indexManager == nil {
		return sm.Result{}, &ServiceNotConfiguredError{Service: "index"}
	}

	name, dropOpts, err := protocol.DecodeIndexDropOpts(payload)
	if err != nil {
		return sm.Result{}, &IncompleteDataError{Reason: "index drop: " + err.Error()}
	}

	if err := f.indexManager.DropIndex(name, dropOpts); err != nil {
		return indexManagerFailure("index-drop", err)
	}

	return sm.Result{Value: revision}, nil
}

// lookupIndex handles read-only index queries during Lookup. It returns
// the query result and true if the query type was recognized, or
// (nil, false) if the query is not an index query.
func (f *FastStateMachine) lookupIndex(query interface{}) (interface{}, bool, error) {
	switch q := query.(type) {
	case index.IndexQueryRequest:
		if f.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := f.indexManager.Query(q.IndexName, q.Value)
		return result, true, err

	case index.IndexScanRequest:
		if f.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := f.indexManager.Scan(q.IndexName, q.Start, q.End)
		return result, true, err

	case index.IndexPageRequest:
		if f.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		return nil, true, &index.PageUnsupportedError{IndexName: q.IndexName, Reason: indexPageUnsupportedReason}

	case index.IndexListRequest:
		if f.indexManager == nil {
			return nil, true, &ServiceNotConfiguredError{Service: "index"}
		}
		result, err := f.indexManager.List()
		return result, true, err

	default:
		return nil, false, nil
	}
}
