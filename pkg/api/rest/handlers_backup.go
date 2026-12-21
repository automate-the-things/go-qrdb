// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// backupRequestTimeout bounds backup endpoints. Backup capture and restore
// stream shard snapshots, which can take longer than a typical KV op, so the
// budget is wider than the tenant endpoints'.
const backupRequestTimeout = 60 * time.Second

// tenantExportWriteBound is how long past its arrival a tenant export may be
// answered: the service's backupRequestTimeout and room to write the bundle
// or its transfer ID. It is longer than the server's WriteTimeout, so the
// handler moves its write deadline to it rather than lose a finished
// export's answer to a reset stream.
const tenantExportWriteBound = backupRequestTimeout + 10*time.Second

// ---------------------------------------------------------------------------
// Backup request/response types
// ---------------------------------------------------------------------------

// createBackupRequest is the JSON payload for POST /v1/backups. An empty
// shard_ids list backs up every shard on the host.
type createBackupRequest struct {
	Destination   string            `json:"destination"`
	Compression   string            `json:"compression,omitempty"`
	Encryption    string            `json:"encryption,omitempty"`
	KeyProviderID string            `json:"key_provider_id,omitempty"`
	KeyRef        string            `json:"key_ref,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	ShardIDs      []uint64          `json:"shard_ids,omitempty"`
}

// restoreBackupRequest is the JSON payload for POST /v1/backups/restore. An
// empty target_shards list restores every shard captured in the backup.
type restoreBackupRequest struct {
	BackupID         string   `json:"backup_id"`
	TargetShards     []uint64 `json:"target_shards,omitempty"`
	ValidateFirst    bool     `json:"validate_first,omitempty"`
	DecryptionKeyRef string   `json:"decryption_key_ref,omitempty"`
	AllowPlaintext   bool     `json:"allow_plaintext,omitempty"`
}

// backupResponse is the JSON representation of a backup artifact's metadata.
type backupResponse struct {
	ID            string            `json:"id"`
	Timestamp     string            `json:"timestamp"`
	Size          int64             `json:"size"`
	ShardCount    int               `json:"shard_count"`
	Status        string            `json:"status"`
	Checksum      string            `json:"checksum"`
	Destination   string            `json:"destination"`
	Compression   string            `json:"compression"`
	Encryption    string            `json:"encryption"`
	KeyProviderID string            `json:"key_provider_id,omitempty"`
	Metadata      map[string]string `json:"metadata,omitempty"`
	DurationMs    int64             `json:"duration_ms"`
	ErrorMessage  string            `json:"error_message,omitempty"`
}

// listBackupsResponse is the JSON payload returned by GET /v1/backups/list.
type listBackupsResponse struct {
	Backups []*backupResponse `json:"backups"`
	Total   int               `json:"total"`
}

// shardErrorResponse is the JSON representation of a per-shard restore error.
type shardErrorResponse struct {
	ShardID uint64 `json:"shard_id"`
	Message string `json:"message"`
}

// restoreResultResponse is the JSON payload returned by POST /v1/backups/restore.
type restoreResultResponse struct {
	BackupID       string               `json:"backup_id"`
	ShardsRestored int                  `json:"shards_restored"`
	DurationMs     int64                `json:"duration_ms"`
	Errors         []shardErrorResponse `json:"errors,omitempty"`
}

// verifyResultResponse is the JSON payload returned by POST /v1/backups/{id}/verify.
type verifyResultResponse struct {
	Valid            bool     `json:"valid"`
	ChecksumMatch    bool     `json:"checksum_match"`
	ExpectedChecksum string   `json:"expected_checksum"`
	ActualChecksum   string   `json:"actual_checksum"`
	Errors           []string `json:"errors,omitempty"`
}

// ---------------------------------------------------------------------------
// Backup handlers
// ---------------------------------------------------------------------------

// handleCreateBackup handles POST /v1/backups -- captures a new backup.
func (s *Server) handleCreateBackup(w http.ResponseWriter, r *http.Request) {
	if s.backupSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "backup"})
		return
	}

	var req createBackupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	info, err := s.backupSvc.CreateBackup(ctx, service.BackupOptions{
		Destination:   req.Destination,
		Compression:   service.CompressionType(req.Compression),
		Encryption:    service.EncryptionType(req.Encryption),
		KeyProviderID: req.KeyProviderID,
		KeyRef:        req.KeyRef,
		Metadata:      req.Metadata,
		ShardIDs:      req.ShardIDs,
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(backupToResponse(info))
}

// handleListBackups handles GET /v1/backups/list -- returns all backups.
func (s *Server) handleListBackups(w http.ResponseWriter, r *http.Request) {
	if s.backupSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "backup"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	backups, err := s.backupSvc.ListBackups(ctx)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	resp := make([]*backupResponse, len(backups))
	for i := range backups {
		resp[i] = backupToResponse(&backups[i])
	}

	writeJSON(w, listBackupsResponse{Backups: resp, Total: len(resp)})
}

// handleRestoreBackup handles POST /v1/backups/restore -- restores from a backup.
func (s *Server) handleRestoreBackup(w http.ResponseWriter, r *http.Request) {
	if s.backupSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "backup"})
		return
	}

	var req restoreBackupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	result, err := s.backupSvc.RestoreBackup(ctx, service.RestoreOptions{
		BackupID:         req.BackupID,
		TargetShards:     req.TargetShards,
		ValidateFirst:    req.ValidateFirst,
		DecryptionKeyRef: req.DecryptionKeyRef,
		AllowPlaintext:   req.AllowPlaintext,
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	errs := make([]shardErrorResponse, len(result.Errors))
	for i := range result.Errors {
		errs[i] = shardErrorResponse{ShardID: result.Errors[i].ShardID, Message: result.Errors[i].Message}
	}
	writeJSON(w, restoreResultResponse{
		BackupID:       result.BackupID,
		ShardsRestored: result.ShardsRestored,
		DurationMs:     result.Duration.Milliseconds(),
		Errors:         errs,
	})
}

// exportTenantRequest is the JSON payload for POST /v1/backups/tenant-export.
// KeyRef names the KEK that wraps the bundle's data key; it is required
// because a tenant bundle is never plaintext.
type exportTenantRequest struct {
	TenantID      string `json:"tenant_id"`
	KeyProviderID string `json:"key_provider_id,omitempty"`
	KeyRef        string `json:"key_ref"`
}

// exportTenantResponse is the JSON payload returned by
// POST /v1/backups/tenant-export. Bundle is the sealed, signed bundle
// (base64 in JSON).
// A bundle larger than one chunk (1 MiB) is not inline: TransferID names
// the export transfer POST /v1/backups/tenant-export/read reads it from.
type exportTenantResponse struct {
	BundleID   string   `json:"bundle_id"`
	Databases  []string `json:"databases"`
	Bundle     []byte   `json:"bundle"`
	TransferID string   `json:"transfer_id,omitempty"`
	BundleSize uint64   `json:"bundle_size"`
}

// readTenantExportRequest is the JSON payload for
// POST /v1/backups/tenant-export/read.
type readTenantExportRequest struct {
	TransferID string `json:"transfer_id"`
	Offset     uint64 `json:"offset"`
}

// readTenantExportResponse is up to 1 MiB of the bundle (base64 in
// JSON); EOF reports that Data ends it.
type readTenantExportResponse struct {
	Data []byte `json:"data"`
	EOF  bool   `json:"eof"`
}

// tenantImportTransferResponse names an opened import transfer
// (POST /v1/backups/tenant-import/begin).
type tenantImportTransferResponse struct {
	TransferID string `json:"transfer_id"`
}

// appendTenantImportRequest is the JSON payload for
// POST /v1/backups/tenant-import/append.
type appendTenantImportRequest struct {
	TransferID string `json:"transfer_id"`
	Seq        uint64 `json:"seq"`
	Data       []byte `json:"data"`
}

// tenantTransferIDRequest is the JSON payload for
// POST /v1/backups/tenant-import/commit and /abort.
type tenantTransferIDRequest struct {
	TransferID string `json:"transfer_id"`
}

// importTenantRequest is the JSON payload for POST /v1/backups/tenant-import.
type importTenantRequest struct {
	Bundle           []byte `json:"bundle"`
	Isolation        string `json:"isolation"`
	DecryptionKeyRef string `json:"decryption_key_ref,omitempty"`

	// The imported tenant's first admin, given exactly as to POST
	// /v1/tenants. Nothing about the admin is read from the bundle; an
	// import without AdminUsername is refused as a create is.
	BarrierAutoUnseal bool   `json:"barrier_auto_unseal,omitempty"`
	VolumePool        string `json:"volume_pool,omitempty"`
	AdminUsername     string `json:"admin_username"`
	AdminCSRPEM       string `json:"admin_csr_pem,omitempty"`
	AdminCertPEM      string `json:"admin_cert_pem,omitempty"`
	AdminChainPEM     string `json:"admin_chain_pem,omitempty"`
	TrustAnchorsPEM   string `json:"trust_anchors_pem,omitempty"`
}

// importTenantResponse is the JSON payload returned by
// POST /v1/backups/tenant-import.
type importTenantResponse struct {
	BundleID  string   `json:"bundle_id"`
	TenantID  string   `json:"tenant_id"`
	Isolation string   `json:"isolation"`
	Databases []string `json:"databases"`
	// Admin is the imported tenant's first admin.
	Admin *tenantAdminResponse `json:"admin,omitempty"`
}

// tenantTransfer returns the backup service's tenant export/import side,
// or writes 501 and returns false when the server has none.
func (s *Server) tenantTransfer(w http.ResponseWriter) (service.TenantTransferServicer, bool) {
	if s.backupSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "backup"})
		return nil, false
	}
	transfer, ok := s.backupSvc.(service.TenantTransferServicer)
	if !ok {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "tenant transfer"})
		return nil, false
	}
	return transfer, true
}

// handleExportTenant handles POST /v1/backups/tenant-export -- seals every
// database of one tenant into a signed bundle.
func (s *Server) handleExportTenant(w http.ResponseWriter, r *http.Request) {
	transfer, ok := s.tenantTransfer(w)
	if !ok {
		return
	}
	var req exportTenantRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	// The service builds the whole bundle before answering, even with a
	// transfer ID, within backupRequestTimeout: longer than the server's
	// WriteTimeout, so the write deadline moves past it, counted from the
	// request's arrival like the service's own bound.
	extendWriteDeadline(w, r, tenantExportWriteBound)
	ctx, cancel := requestBoundContext(r, backupRequestTimeout)
	defer cancel()
	opts := service.ExportTenantOptions{
		TenantID:      req.TenantID,
		KeyProviderID: req.KeyProviderID,
		KeyRef:        req.KeyRef,
	}
	if sessions, ok := transfer.(service.TenantTransferSessionServicer); ok {
		begin, err := sessions.BeginTenantExport(ctx, opts)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		writeJSON(w, exportTenantResponse{
			BundleID: begin.BundleID, Databases: begin.Databases, Bundle: begin.Bundle,
			TransferID: begin.TransferID, BundleSize: begin.Size,
		})
		return
	}
	result, err := transfer.ExportTenantBundle(ctx, opts)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, exportTenantResponse{
		BundleID: result.BundleID, Databases: result.Databases, Bundle: result.Bundle,
		BundleSize: uint64(len(result.Bundle)),
	})
}

// tenantTransferSessions returns the backup service's chunked tenant
// transfer side, or writes 501 and returns false when it has none.
func (s *Server) tenantTransferSessions(w http.ResponseWriter) (service.TenantTransferSessionServicer, bool) {
	transfer, ok := s.tenantTransfer(w)
	if !ok {
		return nil, false
	}
	sessions, ok := transfer.(service.TenantTransferSessionServicer)
	if !ok {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "tenant transfer sessions"})
		return nil, false
	}
	return sessions, true
}

// decodeTenantTransfer resolves the session side and decodes the body
// into req, writing the error and returning nil on failure.
func decodeTenantTransfer[T any](s *Server, w http.ResponseWriter, r *http.Request, req *T) service.TenantTransferSessionServicer {
	sessions, ok := s.tenantTransferSessions(w)
	if !ok {
		return nil
	}
	if err := json.NewDecoder(r.Body).Decode(req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return nil
	}
	return sessions
}

// handleReadTenantExport handles POST /v1/backups/tenant-export/read --
// the next piece of an export transfer.
func (s *Server) handleReadTenantExport(w http.ResponseWriter, r *http.Request) {
	var req readTenantExportRequest
	sessions := decodeTenantTransfer(s, w, r, &req)
	if sessions == nil {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	chunk, err := sessions.ReadTenantExport(ctx, req.TransferID, req.Offset)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, readTenantExportResponse{Data: chunk.Data, EOF: chunk.EOF})
}

// handleBeginTenantImport handles POST /v1/backups/tenant-import/begin --
// opens an import transfer; the body is tenant-import's with no bundle.
func (s *Server) handleBeginTenantImport(w http.ResponseWriter, r *http.Request) {
	var req importTenantRequest
	sessions := decodeTenantTransfer(s, w, r, &req)
	if sessions == nil {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	id, err := sessions.BeginTenantImport(ctx, req.options())
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, tenantImportTransferResponse{TransferID: id})
}

// handleAppendTenantImport handles POST /v1/backups/tenant-import/append --
// stages the next piece of an import transfer.
func (s *Server) handleAppendTenantImport(w http.ResponseWriter, r *http.Request) {
	var req appendTenantImportRequest
	sessions := decodeTenantTransfer(s, w, r, &req)
	if sessions == nil {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	if err := sessions.AppendTenantImport(ctx, req.TransferID, req.Seq, req.Data); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// tenantImportWriteBound is how long, from its arrival, an import that
// creates a tenant (inline or by committing a transfer) may run and still
// be answered: the service's own import budget, the cleanup of a failed
// activation after it, and room to write the answer. Both are longer than
// the server's WriteTimeout, so the handler moves its write deadline to
// this bound rather than lose a committed import's answer (and its first
// admin's certificate) to a reset stream.
const tenantImportWriteBound = service.TenantImportTimeout + service.TenantImportUndoTimeout + 10*time.Second

// handleCommitTenantImport handles POST /v1/backups/tenant-import/commit --
// verifies the staged bundle and creates its tenant.
func (s *Server) handleCommitTenantImport(w http.ResponseWriter, r *http.Request) {
	var req tenantTransferIDRequest
	sessions := decodeTenantTransfer(s, w, r, &req)
	if sessions == nil {
		return
	}
	extendWriteDeadline(w, r, tenantImportWriteBound)
	ctx, cancel := requestBoundContext(r, tenantImportWriteBound)
	defer cancel()
	result, err := sessions.CommitTenantImport(ctx, req.TransferID)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, importTenantResultResponse(result))
}

// handleAbortTenantImport handles POST /v1/backups/tenant-import/abort --
// releases a transfer.
func (s *Server) handleAbortTenantImport(w http.ResponseWriter, r *http.Request) {
	var req tenantTransferIDRequest
	sessions := decodeTenantTransfer(s, w, r, &req)
	if sessions == nil {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	if err := sessions.AbortTenantImport(ctx, req.TransferID); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleImportTenant handles POST /v1/backups/tenant-import -- creates the
// bundle's tenant on the requested isolation rung and restores its
// databases. A refused bundle leaves nothing behind.
func (s *Server) handleImportTenant(w http.ResponseWriter, r *http.Request) {
	transfer, ok := s.tenantTransfer(w)
	if !ok {
		return
	}
	var req importTenantRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	extendWriteDeadline(w, r, tenantImportWriteBound)
	ctx, cancel := requestBoundContext(r, tenantImportWriteBound)
	defer cancel()
	result, err := transfer.ImportTenantBundle(ctx, req.options())
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, importTenantResultResponse(result))
}

// options maps the request onto the service's import options.
func (req *importTenantRequest) options() service.ImportTenantOptions {
	return service.ImportTenantOptions{
		Bundle:           req.Bundle,
		Isolation:        tenant.IsolationType(req.Isolation),
		DecryptionKeyRef: req.DecryptionKeyRef,
		FirstAdmin: &service.OnboardTenantRequest{
			BarrierAutoUnseal: req.BarrierAutoUnseal,
			VolumePool:        req.VolumePool,
			AdminUsername:     req.AdminUsername,
			AdminCSRPEM:       []byte(req.AdminCSRPEM),
			AdminCertPEM:      []byte(req.AdminCertPEM),
			AdminChainPEM:     []byte(req.AdminChainPEM),
			TrustAnchorsPEM:   []byte(req.TrustAnchorsPEM),
		},
	}
}

// importTenantResultResponse maps an import's result onto the wire.
func importTenantResultResponse(result *service.TenantImportResult) importTenantResponse {
	resp := importTenantResponse{
		BundleID:  result.BundleID,
		TenantID:  result.TenantID,
		Isolation: string(result.Isolation),
		Databases: result.Databases,
	}
	if result.Admin != nil {
		admin := tenantAdminToResponse(result.Admin)
		resp.Admin = &admin
	}
	return resp
}

// handleBackupByID dispatches backup operations that carry a backup ID in the
// URL path.
//
// Routes:
//   - GET    /v1/backups/{id}        -> get backup
//   - DELETE /v1/backups/{id}        -> delete backup
//   - POST   /v1/backups/{id}/verify -> verify backup
func (s *Server) handleBackupByID(w http.ResponseWriter, r *http.Request) {
	if s.backupSvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "backup"})
		return
	}

	rest := strings.TrimPrefix(r.URL.Path, "/v1/backups/")
	if rest == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "id"})
		return
	}

	// POST /v1/backups/{id}/verify.
	if r.Method == http.MethodPost {
		if id, found := strings.CutSuffix(rest, "/verify"); found && id != "" {
			s.handleVerifyBackup(w, r, id)
			return
		}
		w.Header().Set("Allow", "GET, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	id := rest
	switch r.Method {
	case http.MethodGet:
		s.handleGetBackup(w, r, id)
	case http.MethodDelete:
		s.handleDeleteBackup(w, r, id)
	default:
		w.Header().Set("Allow", "GET, DELETE, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleGetBackup handles GET /v1/backups/{id} -- retrieves backup metadata.
func (s *Server) handleGetBackup(w http.ResponseWriter, r *http.Request, id string) {
	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	info, err := s.backupSvc.GetBackup(ctx, id)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, backupToResponse(info))
}

// handleDeleteBackup handles DELETE /v1/backups/{id} -- removes a backup.
func (s *Server) handleDeleteBackup(w http.ResponseWriter, r *http.Request, id string) {
	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	if err := s.backupSvc.DeleteBackup(ctx, id); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleVerifyBackup handles POST /v1/backups/{id}/verify -- verifies integrity.
func (s *Server) handleVerifyBackup(w http.ResponseWriter, r *http.Request, id string) {
	ctx, cancel := context.WithTimeout(r.Context(), backupRequestTimeout)
	defer cancel()
	result, err := s.backupSvc.VerifyBackup(ctx, id)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, verifyResultResponse{
		Valid:            result.Valid,
		ChecksumMatch:    result.ChecksumMatch,
		ExpectedChecksum: result.ExpectedChecksum,
		ActualChecksum:   result.ActualChecksum,
		Errors:           result.Errors,
	})
}

// ---------------------------------------------------------------------------
// Backup conversion and error mapping
// ---------------------------------------------------------------------------

// backupToResponse converts a service.BackupInfo to its JSON response.
func backupToResponse(info *service.BackupInfo) *backupResponse {
	if info == nil {
		return nil
	}
	return &backupResponse{
		ID:            info.ID,
		Timestamp:     info.Timestamp.Format(time.RFC3339),
		Size:          info.Size,
		ShardCount:    info.ShardCount,
		Status:        string(info.Status),
		Checksum:      info.Checksum,
		Destination:   info.Destination,
		Compression:   string(info.Compression),
		Encryption:    string(info.Encryption),
		KeyProviderID: info.KeyProviderID,
		Metadata:      info.Metadata,
		DurationMs:    info.Duration.Milliseconds(),
		ErrorMessage:  info.ErrorMessage,
	}
}
