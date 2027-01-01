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
	"errors"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// vlogApplyFunc applies one OpVerifiableLog sub-type's body to logs and
// returns the result value: the first index an Append assigned, the number
// of bodies an ExpireBodies removed, 0 otherwise.
type vlogApplyFunc func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error)

var vlogApplyFuncs = map[byte]vlogApplyFunc{
	protocol.VerifiableLogSubtypeCreate: func(logs *vlog.Chain, _ storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, desc, key, err := protocol.DecodeVerifiableLogCreate(tenantID, body)
		if err != nil {
			return 0, err
		}
		if key != nil {
			return 0, logs.CreateWithKey(w, id, desc, *key)
		}
		return 0, logs.Create(w, id, desc)
	},
	protocol.VerifiableLogSubtypeAppend: func(logs *vlog.Chain, _ storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, entries, err := protocol.DecodeVerifiableLogAppend(tenantID, body)
		if err != nil {
			return 0, err
		}
		// The audit instance is refused here (ReservedLogError): only the
		// AuditAppend sub-type reaches it.
		return logs.AppendEntries(w, id, entries)
	},
	protocol.VerifiableLogSubtypeAppendSealed: func(logs *vlog.Chain, _ storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, leaves, err := protocol.DecodeVerifiableLogAppendSealed(tenantID, body)
		if err != nil {
			return 0, err
		}
		// Apply folds the proposer's leaf hashes and stores the sealed
		// bodies; it never sees the plaintext, so a replica whose database
		// barrier is sealed applies it too. The audit instance is refused
		// as for Append.
		return logs.AppendSealed(w, id, leaves)
	},
	protocol.VerifiableLogSubtypeAuditAppend: func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, entries, err := protocol.DecodeVerifiableLogAuditAppend(tenantID, body)
		if err != nil {
			return 0, err
		}
		if !vlog.IsAuditLog(id) {
			return 0, &vlog.NotAuditLogError{ID: id}
		}
		// The audit instance (docs/databases/architecture.md §7): each
		// entry is an audit event, validated and linked into the linear
		// chain by pkg/audit, and its record is the leaf. The result is
		// the last event's sequence, as OpAuditAppend's is.
		//
		// A marked onboarding event looks up an earlier unmarked event of
		// its identity, which may be staged earlier in this same apply
		// batch, so the lookup reads through the batch: w itself when it
		// reads its own staged writes (both state machines' apply batches
		// do), else r.
		return audit.ChainOn(logs).AppendToInstance(applyReadWriter(r, w), id.TenantID, entries)
	},
	protocol.VerifiableLogSubtypeAuditAppendOnce: func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, attr, entry, err := protocol.DecodeVerifiableLogAuditAppendOnce(tenantID, body)
		if err != nil {
			return 0, err
		}
		if !vlog.IsAuditLog(id) {
			return 0, &vlog.NotAuditLogError{ID: id}
		}
		// The marker check reads what this Update staged before r, so the
		// same keyed event proposed twice applies once (go-qrdb#1783). The
		// result is the event's sequence, 0 when it was already recorded.
		seq, _, err := audit.ChainOn(logs).AppendOnceToInstance(r, w, id.TenantID, attr, entry)
		return seq, err
	},
	protocol.VerifiableLogSubtypeCheckpoint: func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, size, root, signed, err := protocol.DecodeVerifiableLogCheckpoint(tenantID, body)
		if err != nil {
			return 0, err
		}
		return 0, logs.Checkpoint(r, w, id, size, root, signed)
	},
	protocol.VerifiableLogSubtypeAddCosignatures: func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, note, err := protocol.DecodeVerifiableLogAddCosignatures(tenantID, body)
		if err != nil {
			return 0, err
		}
		return 0, logs.AddCosignatures(r, w, id, note)
	},
	protocol.VerifiableLogSubtypeExpireBodies: func(logs *vlog.Chain, _ storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, cutoff, err := protocol.DecodeVerifiableLogExpireBodies(tenantID, body)
		if err != nil {
			return 0, err
		}
		// The audit instance is refused here (ReservedLogError): its
		// retention is audit Prune (OpAuditPrune).
		expired, err := logs.ExpireBodies(w, id, cutoff)
		return uint64(expired), err
	},
	protocol.VerifiableLogSubtypeRotateKey: func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, next, record, err := protocol.DecodeVerifiableLogRotateKey(tenantID, body)
		if err != nil {
			return 0, err
		}
		return uint64(next.Version), logs.RotateKey(r, w, id, next, record)
	},
	protocol.VerifiableLogSubtypeCreateSealedKey: func(logs *vlog.Chain, _ storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, desc, key, err := protocol.DecodeVerifiableLogCreate(tenantID, body)
		if err != nil {
			return 0, err
		}
		if key == nil {
			return 0, &protocol.InvalidCommandError{Reason: "verifiable log create sealed key: no key record"}
		}
		// The record's PKCS8 is sealed under the database's barrier; apply
		// stores it as it is and never opens it.
		return 0, logs.CreateWithSealedKey(w, id, desc, *key)
	},
	protocol.VerifiableLogSubtypeRotateSealedKey: func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		id, next, record, err := protocol.DecodeVerifiableLogRotateKey(tenantID, body)
		if err != nil {
			return 0, err
		}
		if record == nil {
			return 0, &protocol.InvalidCommandError{Reason: "verifiable log rotate sealed key: no key record"}
		}
		return uint64(next.Version), logs.RotateSealedKey(r, w, id, next, *record)
	},
	protocol.VerifiableLogSubtypeDropDatabase: func(logs *vlog.Chain, r storage.Reader, w vlog.Writer, tenantID string, body []byte) (uint64, error) {
		database, incarnation, err := protocol.DecodeVerifiableLogDropDatabase(tenantID, body)
		if err != nil {
			return 0, err
		}
		// Bounded: the result is the number of records this step deleted,
		// and the proposer repeats the command until it is 0. Only logs of
		// the dropped incarnation go: a stale drop leaves a re-created
		// database's logs alone.
		deleted, err := logs.DropDatabase(r, w, tenantID, database, incarnation)
		return uint64(deleted), err
	},
}

// vlogRefusals recognise the vlog errors a command is refused with that the
// log service answers with their typed error, each by its log-refusal reason
// and the tree size it names. Every other refusal takes RefusalResult's
// generic kind.
var vlogRefusals = []func(err error) (reason protocol.LogRefusalReason, size uint64, ok bool){
	func(err error) (protocol.LogRefusalReason, uint64, bool) {
		_, ok := errors.AsType[*vlog.LogNotFoundError](err)
		return protocol.LogRefusalNotFound, 0, ok
	},
	func(err error) (protocol.LogRefusalReason, uint64, bool) {
		_, ok := errors.AsType[*vlog.LogExistsError](err)
		return protocol.LogRefusalExists, 0, ok
	},
	func(err error) (protocol.LogRefusalReason, uint64, bool) {
		e, ok := errors.AsType[*vlog.CheckpointExistsError](err)
		if !ok {
			return 0, 0, false
		}
		return protocol.LogRefusalCheckpointExists, e.Size, true
	},
	func(err error) (protocol.LogRefusalReason, uint64, bool) {
		_, ok := errors.AsType[*vlog.ExpireNotAllowedError](err)
		return protocol.LogRefusalExpireNotAllowed, 0, ok
	},
}

// ApplyVerifiableLog applies one committed OpVerifiableLog payload to logs,
// the state machine's log registry, staging its writes through w; r is the
// state machine's committed storage, which a Checkpoint reads tree nodes
// from beneath what this update has staged. Both state machine families
// dispatch the opcode here, so they classify every outcome identically:
//
//   - A framing this binary does not recognise -- a truncated header or an
//     unknown sub-type -- is returned as an error and halts apply, the same
//     class as protocol.UnknownOpError and as OpAuditAppend's rule.
//   - A fault in this replica's own table (vlog.TableWriteError,
//     vlog.TableReadError, vlog.CorruptTableError) is returned as an error
//     and halts apply: it is local to this replica, so answering it as a
//     refusal would diverge from peers that applied the entry.
//   - Everything else -- a malformed sub-type body, a missing or existing
//     log, an out-of-range or mismatched checkpoint, a state machine built
//     without a registry -- is a deterministic consequence of the committed
//     bytes that every replica reaches alike, answered as a refusal: one of
//     vlogRefusals under its protocol.EncodeLogRefusal reason, so the log
//     service answers it with its typed vlog error, and any other with
//     RefusalResult.
//
// applyReadWriter returns w as a vlog.ReadWriter: w itself when it already
// reads its own staged writes, else a pair that Sets to w and Gets from r.
func applyReadWriter(r storage.Reader, w vlog.Writer) vlog.ReadWriter {
	if rw, ok := w.(vlog.ReadWriter); ok {
		return rw
	}
	return splitReadWriter{Writer: w, r: r}
}

// splitReadWriter stages writes into Writer and reads from r.
type splitReadWriter struct {
	vlog.Writer
	r storage.Reader
}

// Get reads key from r.
func (s splitReadWriter) Get(key []byte) ([]byte, error) {
	return s.r.Get(key)
}

func ApplyVerifiableLog(logs *vlog.Chain, r storage.Reader, w vlog.Writer, payload []byte) (sm.Result, error) {
	subtype, tenantID, body, err := protocol.DecodeVerifiableLogCommand(payload)
	if err != nil {
		return sm.Result{}, err
	}
	apply, ok := vlogApplyFuncs[subtype]
	if !ok {
		return sm.Result{}, &protocol.InvalidCommandError{Reason: "verifiable log command: unknown sub-type"}
	}
	if logs == nil {
		return RefusalResult(&ServiceNotConfiguredError{Service: "vlog"}), nil
	}
	value, err := apply(logs, r, w, tenantID, body)
	if err != nil {
		if IsLogTableFault(err) {
			return sm.Result{}, err
		}
		// A refusal the log service answers with its typed vlog error carries
		// its own marker, so the type survives the proposal (go-qrdb#912).
		for _, refusal := range vlogRefusals {
			if reason, size, ok := refusal(err); ok {
				return sm.Result{Data: protocol.EncodeLogRefusal(reason, size, err.Error())}, nil
			}
		}
		return RefusalResult(err), nil
	}
	return sm.Result{Value: value}, nil
}

// IsLogTableFault reports whether err is a fault in this replica's own log
// table rather than a property of the committed command: a table write or
// read fault, or a corrupt table. Such a fault must halt apply (a Go
// error), never be answered as a refusal its peers did not make; the audit
// append handlers of the engines apply the same rule.
func IsLogTableFault(err error) bool {
	var twe *vlog.TableWriteError
	var tre *vlog.TableReadError
	var cte *vlog.CorruptTableError
	return errors.As(err, &twe) || errors.As(err, &tre) || errors.As(err, &cte)
}
