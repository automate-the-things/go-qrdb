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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// Chunked tenant transfers move a tenant bundle larger than one wire
// message. An export transfer holds a sealed bundle the caller reads in
// pieces; an import transfer stages the pieces the caller appends, and
// its commit runs the whole-bundle import, which verifies the entire
// bundle before the tenant is published. Transfers live in memory on the
// node that began them.
const (
	// TenantTransferChunkBytes is the largest piece a transfer reads or
	// appends at once, well inside every transport's message cap.
	TenantTransferChunkBytes = 1 << 20
	// TenantTransferMaxOpen is the most transfers open on a node at once.
	TenantTransferMaxOpen = 8
	// TenantTransferIdleTimeout is how long a transfer may sit unused
	// before it is released.
	TenantTransferIdleTimeout = 15 * time.Minute
	// TenantTransferMaxBundleBytes is the largest bundle an import
	// transfer stages.
	TenantTransferMaxBundleBytes = 1 << 30
)

// TenantTransferSessionServicer is the chunked tenant transfer surface
// the wire transports serve for bundles larger than one message.
// *BackupService implements it.
type TenantTransferSessionServicer interface {
	// BeginTenantExport seals the tenant's bundle. A bundle of at most
	// TenantTransferChunkBytes comes back inline and opens no transfer;
	// a larger one opens a transfer ReadTenantExport reads.
	BeginTenantExport(ctx context.Context, opts ExportTenantOptions) (*TenantExportBegin, error)
	// ReadTenantExport returns up to TenantTransferChunkBytes of the
	// bundle from offset. The read that reaches the end releases the
	// transfer.
	ReadTenantExport(ctx context.Context, transferID string, offset uint64) (*TenantExportChunk, error)
	// BeginTenantImport opens an import transfer for opts, whose Bundle
	// must be empty.
	BeginTenantImport(ctx context.Context, opts ImportTenantOptions) (string, error)
	// AppendTenantImport stages chunk seq (0, 1, ...). A replay of the
	// last chunk with the same bytes is a no-op.
	AppendTenantImport(ctx context.Context, transferID string, seq uint64, chunk []byte) error
	// CommitTenantImport releases the transfer and imports the staged
	// bundle.
	CommitTenantImport(ctx context.Context, transferID string) (*TenantImportResult, error)
	// AbortTenantImport releases a transfer without importing anything.
	AbortTenantImport(ctx context.Context, transferID string) error
}

var _ TenantTransferSessionServicer = (*BackupService)(nil)

// TenantExportBegin is what BeginTenantExport returns: either the whole
// bundle inline (TransferID empty) or a transfer to read it from.
type TenantExportBegin struct {
	BundleID   string
	Databases  []string // sorted
	TransferID string
	// Size is the bundle's length in bytes.
	Size uint64
	// Bundle is the whole bundle when it fits one chunk; empty when a
	// transfer was opened.
	Bundle []byte
}

// TenantExportChunk is one piece of an export transfer.
type TenantExportChunk struct {
	Data []byte
	// EOF reports that Data ends the bundle; the transfer is released.
	EOF bool
}

// TenantTransferNotFoundError refuses a transfer ID that is unknown,
// expired, finished, of the other kind, or begun by another identity.
type TenantTransferNotFoundError struct{ TransferID string }

func (e *TenantTransferNotFoundError) Error() string {
	return fmt.Sprintf("service: tenant transfer %q not found", e.TransferID)
}

// TenantTransferSequenceError refuses an append out of sequence, or a
// replay whose bytes differ from the chunk it repeats.
type TenantTransferSequenceError struct {
	TransferID string
	Want, Got  uint64
}

func (e *TenantTransferSequenceError) Error() string {
	return fmt.Sprintf("service: tenant transfer %q: chunk %d out of sequence, next is %d", e.TransferID, e.Got, e.Want)
}

// TenantTransferChunkError refuses an empty chunk or one larger than
// TenantTransferChunkBytes.
type TenantTransferChunkError struct{ Size int }

func (e *TenantTransferChunkError) Error() string {
	return fmt.Sprintf("service: tenant transfer chunk of %d bytes, want 1 to %d", e.Size, TenantTransferChunkBytes)
}

// TenantTransferTooLargeError refuses an append that takes the staged
// bundle over the size cap; the transfer is released.
type TenantTransferTooLargeError struct{ Max int64 }

func (e *TenantTransferTooLargeError) Error() string {
	return fmt.Sprintf("service: tenant bundle exceeds %d bytes", e.Max)
}

// TenantTransferLimitError refuses a transfer when TenantTransferMaxOpen
// are already open on the node.
type TenantTransferLimitError struct{ Max int }

func (e *TenantTransferLimitError) Error() string {
	return fmt.Sprintf("service: %d tenant transfers already open on this node", e.Max)
}

// TenantTransferOffsetError refuses a read past the bundle's end.
type TenantTransferOffsetError struct{ Offset, Size uint64 }

func (e *TenantTransferOffsetError) Error() string {
	return fmt.Sprintf("service: tenant transfer offset %d is past the bundle's %d bytes", e.Offset, e.Size)
}

// TenantTransferInlineBundleError refuses BeginTenantImport with a
// bundle inline: the bundle travels by AppendTenantImport.
type TenantTransferInlineBundleError struct{}

func (e *TenantTransferInlineBundleError) Error() string {
	return "service: an import transfer takes its bundle by append, not inline"
}

// tenantTransferSession is one open transfer.
type tenantTransferSession struct {
	owner    string
	export   bool
	lastUsed time.Time
	// export: the sealed bundle. import: the bytes staged so far.
	data []byte
	// import only.
	opts    ImportTenantOptions
	nextSeq uint64
	last    []byte
}

// tenantTransferSessions is the node's open transfers.
type tenantTransferSessions struct {
	mu   sync.Mutex
	open map[string]*tenantTransferSession
}

func (s *BackupService) transferClock() time.Time {
	if s.transferNow != nil {
		return s.transferNow()
	}
	return time.Now()
}

func (s *BackupService) transferCap() int64 {
	if s.transferMaxBytes > 0 {
		return s.transferMaxBytes
	}
	return TenantTransferMaxBundleBytes
}

// transferOwner names the identity a transfer belongs to; a context
// with no identity (an embedded caller) owns as the empty name.
func transferOwner(ctx context.Context) string {
	id := auth.IdentityFromContext(ctx)
	if id == nil {
		return ""
	}
	return id.TenantID + "\x00" + id.Subject
}

// sweepLocked releases every transfer idle past the timeout.
func (s *BackupService) sweepLocked(now time.Time) {
	for id, t := range s.sessions.open {
		if now.Sub(t.lastUsed) > TenantTransferIdleTimeout {
			delete(s.sessions.open, id)
		}
	}
}

// openLocked registers t under a fresh ID, or refuses at the limit.
func (s *BackupService) openLocked(t *tenantTransferSession) (string, error) {
	s.sweepLocked(t.lastUsed)
	if len(s.sessions.open) >= TenantTransferMaxOpen {
		return "", &TenantTransferLimitError{Max: TenantTransferMaxOpen}
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("service: tenant transfer id: %w", err)
	}
	id := hex.EncodeToString(raw[:])
	if s.sessions.open == nil {
		s.sessions.open = make(map[string]*tenantTransferSession)
	}
	s.sessions.open[id] = t
	return id, nil
}

// lookupLocked returns the caller's live transfer of the given kind.
func (s *BackupService) lookupLocked(ctx context.Context, id string, export bool, now time.Time) (*tenantTransferSession, error) {
	s.sweepLocked(now)
	t, ok := s.sessions.open[id]
	if !ok || t.export != export || t.owner != transferOwner(ctx) {
		return nil, &TenantTransferNotFoundError{TransferID: id}
	}
	t.lastUsed = now
	return t, nil
}

// BeginTenantExport implements TenantTransferSessionServicer.
func (s *BackupService) BeginTenantExport(ctx context.Context, opts ExportTenantOptions) (*TenantExportBegin, error) {
	res, err := s.ExportTenantBundle(ctx, opts)
	if err != nil {
		return nil, err
	}
	out := &TenantExportBegin{BundleID: res.BundleID, Databases: res.Databases, Size: uint64(len(res.Bundle))}
	if len(res.Bundle) <= TenantTransferChunkBytes {
		out.Bundle = res.Bundle
		return out, nil
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	id, err := s.openLocked(&tenantTransferSession{owner: transferOwner(ctx), export: true, lastUsed: s.transferClock(), data: res.Bundle})
	if err != nil {
		return nil, err
	}
	out.TransferID = id
	return out, nil
}

// ReadTenantExport implements TenantTransferSessionServicer.
func (s *BackupService) ReadTenantExport(ctx context.Context, transferID string, offset uint64) (*TenantExportChunk, error) {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	t, err := s.lookupLocked(ctx, transferID, true, s.transferClock())
	if err != nil {
		return nil, err
	}
	size := uint64(len(t.data))
	if offset > size {
		return nil, &TenantTransferOffsetError{Offset: offset, Size: size}
	}
	end := min(offset+TenantTransferChunkBytes, size)
	chunk := &TenantExportChunk{Data: append([]byte(nil), t.data[offset:end]...), EOF: end == size}
	if chunk.EOF {
		delete(s.sessions.open, transferID)
	}
	return chunk, nil
}

// BeginTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) BeginTenantImport(ctx context.Context, opts ImportTenantOptions) (string, error) {
	if len(opts.Bundle) != 0 {
		return "", &TenantTransferInlineBundleError{}
	}
	if !validImportIsolation(opts.Isolation) {
		return "", &TenantImportIsolationError{Isolation: opts.Isolation}
	}
	s.transfer.mu.RLock()
	dst := s.transfer.dst
	s.transfer.mu.RUnlock()
	if dst == nil {
		return "", &TenantTransferNotConfiguredError{}
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	return s.openLocked(&tenantTransferSession{owner: transferOwner(ctx), lastUsed: s.transferClock(), opts: opts})
}

// AppendTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) AppendTenantImport(ctx context.Context, transferID string, seq uint64, chunk []byte) error {
	if len(chunk) == 0 || len(chunk) > TenantTransferChunkBytes {
		return &TenantTransferChunkError{Size: len(chunk)}
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	t, err := s.lookupLocked(ctx, transferID, false, s.transferClock())
	if err != nil {
		return err
	}
	if t.nextSeq > 0 && seq == t.nextSeq-1 {
		if bytes.Equal(chunk, t.last) {
			return nil
		}
		return &TenantTransferSequenceError{TransferID: transferID, Want: t.nextSeq, Got: seq}
	}
	if seq != t.nextSeq {
		return &TenantTransferSequenceError{TransferID: transferID, Want: t.nextSeq, Got: seq}
	}
	if maxBytes := s.transferCap(); int64(len(t.data))+int64(len(chunk)) > maxBytes {
		delete(s.sessions.open, transferID)
		return &TenantTransferTooLargeError{Max: maxBytes}
	}
	t.data = append(t.data, chunk...)
	t.last = append(t.last[:0], chunk...)
	t.nextSeq++
	return nil
}

// CommitTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) CommitTenantImport(ctx context.Context, transferID string) (*TenantImportResult, error) {
	s.sessions.mu.Lock()
	t, err := s.lookupLocked(ctx, transferID, false, s.transferClock())
	if err == nil {
		delete(s.sessions.open, transferID)
	}
	s.sessions.mu.Unlock()
	if err != nil {
		return nil, err
	}
	opts := t.opts
	opts.Bundle = t.data
	return s.ImportTenantBundle(ctx, opts)
}

// AbortTenantImport implements TenantTransferSessionServicer. It
// releases an export transfer too.
func (s *BackupService) AbortTenantImport(ctx context.Context, transferID string) error {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	now := s.transferClock()
	s.sweepLocked(now)
	t, ok := s.sessions.open[transferID]
	if !ok || t.owner != transferOwner(ctx) {
		return &TenantTransferNotFoundError{TransferID: transferID}
	}
	delete(s.sessions.open, transferID)
	return nil
}

// openTenantTransfers counts the live transfers (tests).
func (s *BackupService) openTenantTransfers() int {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	s.sweepLocked(s.transferClock())
	return len(s.sessions.open)
}

// stagedTenantImport returns a copy of an import transfer's staged bytes
// (tests).
func (s *BackupService) stagedTenantImport(transferID string) []byte {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	t, ok := s.sessions.open[transferID]
	if !ok {
		return nil
	}
	return append([]byte(nil), t.data...)
}
