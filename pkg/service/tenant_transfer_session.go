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
	"bytes"
	"context"
	"crypto/rand"
	"strconv"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// tenantTransferChunkBytes is the largest piece a session reads or
	// appends at once. It is well inside every transport's message cap.
	tenantTransferChunkBytes = 1 << 20
	// tenantTransferMaxOpen bounds the sessions a node holds at once. An
	// export being built and an import being committed count as one each.
	tenantTransferMaxOpen = 8
	// tenantTransferIdleTimeout is how long a session may sit unused before
	// it is released.
	tenantTransferIdleTimeout = 15 * time.Minute
	// tenantTransferMaxBundleBytes is the largest bundle a session holds.
	tenantTransferMaxBundleBytes = 1 << 30
)

// TenantTransferSessionServicer moves a tenant bundle that is larger than one
// transport message in chunks. *BackupService implements it.
//
// A session lives in the memory of the node that began it and belongs to the
// identity that began it. Every other caller gets the answer for a session
// that does not exist, an *ImportSessionNotFoundError. A session is released
// when it is finished, aborted or idle for too long, and when the service is
// closed.
//
// An export is the tenant's own act: it begins only for the tenant the caller
// belongs to, and never for the system tenant. Beyond that the session checks
// no permission: the caller authorizes first.
type TenantTransferSessionServicer interface {
	// BeginTenantExport seals the bundle of the caller's own tenant and opens
	// a session to read it from. An empty opts.TenantID is the caller's
	// tenant; any other tenant, and every export by the system tenant, is
	// refused with *tenant.CrossTenantDeniedError. The tenant's name and
	// isolation are read from its record: opts.TenantName and opts.Isolation
	// are not consulted. The result names the bundle and its databases; its
	// Bundle is empty.
	BeginTenantExport(ctx context.Context, opts ExportTenantOptions) (sessionID string, result *TenantExportResult, err error)
	// ReadTenantExport returns the next piece of the bundle from offset. eof
	// reports that the piece ends the bundle; the session is then released.
	ReadTenantExport(ctx context.Context, sessionID string, offset uint64) (chunk []byte, eof bool, err error)
	// BeginTenantImport opens a session that collects a bundle. opts.Bundle
	// must be empty, and opts must not change until the session has ended.
	// Nothing is created before CommitTenantImport.
	BeginTenantImport(ctx context.Context, opts ImportTenantOptions) (sessionID string, err error)
	// AppendTenantImport adds chunk number seq, counted from 0. A repeat of
	// the last chunk with the same bytes changes nothing. A chunk that takes
	// the bundle over the size cap is refused and releases the session.
	AppendTenantImport(ctx context.Context, sessionID string, seq uint64, chunk []byte) error
	// CommitTenantImport imports the collected bundle as ImportTenant does,
	// which verifies all of it before it creates the tenant. The session
	// ends with the call, whether the import succeeds or fails.
	CommitTenantImport(ctx context.Context, sessionID string) (*TenantImportResult, error)
	// AbortTenantImport releases an import session. No tenant was created.
	AbortTenantImport(ctx context.Context, sessionID string) error
}

var _ TenantTransferSessionServicer = (*BackupService)(nil)

// tenantTransfer is the store the sessions export from and import into.
type tenantTransfer struct {
	src tenantSessionSource
	dst TenantImportTarget
}

// tenantSessionSource is what an export session reads a tenant from: its
// databases, and the record that names it.
type tenantSessionSource interface {
	TenantDatabaseSource
	// tenantExportRecord returns the tenant's record.
	tenantExportRecord(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

var _ tenantSessionSource = (*TenantTransferStore)(nil)

// tenantExportRecord returns the record the node's tenant service keeps.
//
// The caller authorises the access to the tenant first.
func (s *TenantTransferStore) tenantExportRecord(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	return s.Tenants.GetTenant(ctx, tenantID)
}

// ownTenantForExport returns the tenant an export session of the caller is
// of: the caller's own. The system tenant exports none, its own included.
func ownTenantForExport(ctx context.Context, requested string) (string, error) {
	const op = "export the databases"
	own, err := tenant.Confine(ctx, requested, op)
	if err != nil {
		return "", err
	}
	if tenantid.IsSystem(own) {
		return "", &tenant.CrossTenantDeniedError{IdentityTenantID: own, RequestedTenantID: own, Op: op}
	}
	return own, nil
}

// tenantTransferRequestError refuses a malformed session request.
type tenantTransferRequestError struct{ Reason string }

func (e *tenantTransferRequestError) Error() string {
	return "service: tenant transfer: " + e.Reason
}

// tenantTransferOwner is the identity a session belongs to. A context with no
// identity, as an embedded caller has, is known by its tenant alone.
type tenantTransferOwner struct {
	tenantID   string
	subject    string
	userID     uint64
	delegation string // serial of the delegation the caller acts under
}

func tenantTransferOwnerOf(ctx context.Context) tenantTransferOwner {
	owner := tenantTransferOwner{tenantID: tenant.CallerTenant(ctx)}
	id := auth.IdentityFromContext(ctx)
	if id == nil {
		return owner
	}
	owner.subject, owner.userID = id.Subject, id.UserID
	if d, ok := auth.DelegationOf(id); ok {
		owner.delegation = d.Serial
	}
	return owner
}

// tenantTransferSession is one open session.
type tenantTransferSession struct {
	owner  tenantTransferOwner
	export bool
	// busy marks an export that is being built or an import that is being
	// committed. It keeps its place, and no request or expiry reaches it.
	busy     bool
	lastUsed time.Time
	// data is the sealed bundle of an export, or what an import has
	// collected so far.
	data []byte

	// The rest is an import's.
	opts    ImportTenantOptions
	nextSeq uint64
	lastLen int // length of the last chunk, the tail of data
}

// tenantTransferSessions holds a node's open sessions.
type tenantTransferSessions struct {
	mu     sync.Mutex
	open   map[string]*tenantTransferSession
	closed bool
	// expiry releases idle sessions when no request arrives to do it. It is
	// set while a session can become idle.
	expiry interface{ Stop() bool }
	// afterFunc replaces time.AfterFunc in tests.
	afterFunc func(d time.Duration, f func()) interface{ Stop() bool }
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
	return tenantTransferMaxBundleBytes
}

// transferStore returns the attached store. A node has one only when tenant
// bundle signing is configured.
func (s *BackupService) transferStore() (tenantTransfer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.transfer.src == nil || s.transfer.dst == nil {
		return tenantTransfer{}, &TenantExportSigningKeyRequiredError{}
	}
	return s.transfer, nil
}

// sweepLocked releases every session that has been idle for too long.
func (t *tenantTransferSessions) sweepLocked(now time.Time) {
	for id, session := range t.open {
		if !session.busy && now.Sub(session.lastUsed) >= tenantTransferIdleTimeout {
			delete(t.open, id)
		}
	}
}

// lookupLocked returns the caller's open session of the given kind and marks
// it used.
func (t *tenantTransferSessions) lookupLocked(ctx context.Context, id string, export bool, now time.Time) (*tenantTransferSession, error) {
	t.sweepLocked(now)
	session, ok := t.open[id]
	if !ok || session.busy || session.export != export || session.owner != tenantTransferOwnerOf(ctx) {
		return nil, &ImportSessionNotFoundError{SessionID: id}
	}
	session.lastUsed = now
	return session, nil
}

// openTransfer opens session under a fresh ID, or refuses it on a closed or
// full node.
func (s *BackupService) openTransfer(session *tenantTransferSession) (string, error) {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	if s.sessions.closed {
		return "", ErrNodeClosed
	}
	now := s.transferClock()
	s.sessions.sweepLocked(now)
	if len(s.sessions.open) >= tenantTransferMaxOpen {
		return "", &ImportQuotaExceededError{Kind: "sessions", Limit: tenantTransferMaxOpen}
	}
	if s.sessions.open == nil {
		s.sessions.open = make(map[string]*tenantTransferSession)
	}
	id := rand.Text()
	session.lastUsed = now
	s.sessions.open[id] = session
	s.armTransferExpiryLocked(now)
	return id, nil
}

// releaseTransfer releases a session whatever its state.
func (s *BackupService) releaseTransfer(id string) {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	delete(s.sessions.open, id)
}

// armTransferExpiryLocked schedules the release of the session that has been
// idle the longest, unless a release is scheduled or no session can expire.
func (s *BackupService) armTransferExpiryLocked(now time.Time) {
	if s.sessions.expiry != nil {
		return
	}
	idle, wait := false, tenantTransferIdleTimeout
	for _, session := range s.sessions.open {
		if !session.busy {
			idle, wait = true, min(wait, session.lastUsed.Add(tenantTransferIdleTimeout).Sub(now))
		}
	}
	if !idle {
		return
	}
	if s.sessions.afterFunc != nil {
		s.sessions.expiry = s.sessions.afterFunc(wait, s.expireTransfers)
		return
	}
	s.sessions.expiry = time.AfterFunc(wait, s.expireTransfers)
}

// expireTransfers releases the idle sessions and schedules the next release.
func (s *BackupService) expireTransfers() {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	now := s.transferClock()
	s.sessions.expiry = nil
	s.sessions.sweepLocked(now)
	s.armTransferExpiryLocked(now)
}

// closeTransfers releases every session and refuses new ones.
func (s *BackupService) closeTransfers() {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	s.sessions.closed = true
	s.sessions.open = nil
	if s.sessions.expiry != nil {
		s.sessions.expiry.Stop()
		s.sessions.expiry = nil
	}
}

// BeginTenantExport implements TenantTransferSessionServicer.
func (s *BackupService) BeginTenantExport(ctx context.Context, opts ExportTenantOptions) (string, *TenantExportResult, error) {
	own, err := ownTenantForExport(ctx, opts.TenantID)
	if err != nil {
		return "", nil, err
	}
	opts.TenantID = own
	store, err := s.transferStore()
	if err != nil {
		return "", nil, err
	}
	// The session is opened before anything is read, so that a full node does
	// not build a bundle it cannot hold.
	session := &tenantTransferSession{owner: tenantTransferOwnerOf(ctx), export: true, busy: true}
	id, err := s.openTransfer(session)
	if err != nil {
		return "", nil, err
	}
	ready := false
	defer func() {
		if !ready {
			s.releaseTransfer(id)
		}
	}()
	result, err := s.buildTransfer(ctx, store.src, opts, session)
	if err != nil {
		return "", nil, err
	}
	ready = true
	return id, result, nil
}

// buildTransfer exports the tenant into session, named as its record names it,
// and makes the session readable.
func (s *BackupService) buildTransfer(ctx context.Context, src tenantSessionSource, opts ExportTenantOptions, session *tenantTransferSession) (*TenantExportResult, error) {
	record, err := src.tenantExportRecord(ctx, opts.TenantID)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	opts.TenantName, opts.Isolation = record.Name, record.EffectiveIsolationType()
	result, err := s.ExportTenant(ctx, src, opts)
	if err != nil {
		return nil, err
	}
	if limit := s.transferCap(); int64(len(result.Bundle)) > limit {
		return nil, &ImportQuotaExceededError{Kind: "bytes", Limit: limit}
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	if s.sessions.closed {
		return nil, ErrNodeClosed
	}
	now := s.transferClock()
	session.data, session.lastUsed, session.busy = result.Bundle, now, false
	s.armTransferExpiryLocked(now)
	result.Bundle = nil
	return result, nil
}

// ReadTenantExport implements TenantTransferSessionServicer.
func (s *BackupService) ReadTenantExport(ctx context.Context, sessionID string, offset uint64) ([]byte, bool, error) {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	session, err := s.sessions.lookupLocked(ctx, sessionID, true, s.transferClock())
	if err != nil {
		return nil, false, err
	}
	size := uint64(len(session.data))
	if offset >= size {
		return nil, false, &tenantTransferRequestError{Reason: "offset " + strconv.FormatUint(offset, 10) +
			" is not inside the bundle's " + strconv.FormatUint(size, 10) + " bytes"}
	}
	end := min(offset+tenantTransferChunkBytes, size)
	chunk := bytes.Clone(session.data[offset:end])
	if end == size {
		delete(s.sessions.open, sessionID)
	}
	return chunk, end == size, nil
}

// BeginTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) BeginTenantImport(ctx context.Context, opts ImportTenantOptions) (string, error) {
	if len(opts.Bundle) != 0 {
		return "", &tenantTransferRequestError{Reason: "an import session takes its bundle in chunks"}
	}
	if !validImportIsolation(opts.Isolation) {
		return "", &TenantImportIsolationError{Isolation: opts.Isolation}
	}
	if _, err := s.transferStore(); err != nil {
		return "", err
	}
	return s.openTransfer(&tenantTransferSession{owner: tenantTransferOwnerOf(ctx), opts: opts})
}

// AppendTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) AppendTenantImport(ctx context.Context, sessionID string, seq uint64, chunk []byte) error {
	if len(chunk) == 0 || len(chunk) > tenantTransferChunkBytes {
		return &tenantTransferRequestError{Reason: "a chunk of " + strconv.Itoa(len(chunk)) +
			" bytes, want 1 to " + strconv.Itoa(tenantTransferChunkBytes)}
	}
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	session, err := s.sessions.lookupLocked(ctx, sessionID, false, s.transferClock())
	if err != nil {
		return err
	}
	if seq != session.nextSeq {
		last := session.data[len(session.data)-session.lastLen:]
		if session.nextSeq > 0 && seq == session.nextSeq-1 && bytes.Equal(chunk, last) {
			return nil
		}
		return &ImportSequenceError{SessionID: sessionID, Got: seq, Want: session.nextSeq}
	}
	if limit := s.transferCap(); int64(len(session.data))+int64(len(chunk)) > limit {
		delete(s.sessions.open, sessionID)
		return &ImportQuotaExceededError{Kind: "bytes", Limit: limit}
	}
	session.data = append(session.data, chunk...)
	session.lastLen = len(chunk)
	session.nextSeq++
	return nil
}

// CommitTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) CommitTenantImport(ctx context.Context, sessionID string) (*TenantImportResult, error) {
	store, err := s.transferStore()
	if err != nil {
		return nil, err
	}
	session, err := s.takeImport(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer s.releaseTransfer(sessionID)
	opts := session.opts
	opts.Bundle = session.data
	return s.ImportTenant(ctx, store.dst, opts)
}

// takeImport marks the caller's import session busy. The session keeps its
// place until the import, which holds the bundle, has ended.
func (s *BackupService) takeImport(ctx context.Context, sessionID string) (*tenantTransferSession, error) {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	session, err := s.sessions.lookupLocked(ctx, sessionID, false, s.transferClock())
	if err != nil {
		return nil, err
	}
	session.busy = true
	return session, nil
}

// AbortTenantImport implements TenantTransferSessionServicer.
func (s *BackupService) AbortTenantImport(ctx context.Context, sessionID string) error {
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	if _, err := s.sessions.lookupLocked(ctx, sessionID, false, s.transferClock()); err != nil {
		return err
	}
	delete(s.sessions.open, sessionID)
	return nil
}
