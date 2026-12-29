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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/writerclass"

// The writer-class record, re-exported so clients and downstream hosts use
// the one type without importing go-qrdb/pkg.

// WriterClass names the kind of writer that manages a stored object.
type WriterClass = writerclass.Class

// The four writer classes.
const (
	// WriterClassSeed is the writer that seeds objects at first boot.
	WriterClassSeed = writerclass.ClassSeed
	// WriterClassAPI is the writer a client drives through the API verbs.
	WriterClassAPI = writerclass.ClassAPI
	// WriterClassDescriptor is the writer that applies and prunes native
	// descriptors.
	WriterClassDescriptor = writerclass.ClassDescriptor
	// WriterClassController is a reconciler writing objects for an owner.
	WriterClassController = writerclass.ClassController
)

// WriterOwnerReference names the owner of an object a controller created.
type WriterOwnerReference = writerclass.OwnerReference

// WriterRecord is the writer-class record stored with an object.
type WriterRecord = writerclass.Record

// WriterOp is a class write: create, update, delete or prune.
type WriterOp = writerclass.Op

// The four class writes.
const (
	// WriterOpCreate creates an object.
	WriterOpCreate = writerclass.OpCreate
	// WriterOpUpdate changes an object's declared state.
	WriterOpUpdate = writerclass.OpUpdate
	// WriterOpDelete deletes an object.
	WriterOpDelete = writerclass.OpDelete
	// WriterOpPrune removes an object its manager no longer declares.
	WriterOpPrune = writerclass.OpPrune
)

// WriterRefusedError is the typed refusal of a write from a writer that does
// not manage the object. IsErrorCode(err, ErrConflict) holds for it and
// IsRetryable(err) does not.
type WriterRefusedError = writerclass.RefusedError

// ErrWriterClassRefused is matched, under errors.Is, by every
// *WriterRefusedError.
var ErrWriterClassRefused = writerclass.ErrRefused
