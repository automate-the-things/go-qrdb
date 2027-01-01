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

package vlog

import "strconv"

// The structured-refusal reasons every transport carries beside the message of
// a verifiable-log refusal, so a client rebuilds the typed error from the
// reason and its metadata without parsing text (go-qrdb#912).
const (
	// ReasonLogExists is the reason of a *LogExistsError.
	ReasonLogExists = "VLOG_LOG_EXISTS"
	// ReasonCheckpointExists is the reason of a *CheckpointExistsError.
	ReasonCheckpointExists = "VLOG_CHECKPOINT_EXISTS"
	// ReasonExpireNotAllowed is the reason of an *ExpireNotAllowedError.
	ReasonExpireNotAllowed = "VLOG_EXPIRE_NOT_ALLOWED"
	// ReasonStaleCheckpoint is the reason of a *StaleCheckpointError.
	ReasonStaleCheckpoint = "VLOG_STALE_CHECKPOINT"
)

// The refusal metadata keys of a LogID and of a tree size.
const (
	refusalKeyTenantID = "tenant_id"
	refusalKeyDatabase = "database"
	refusalKeyLog      = "log"
	refusalKeySize     = "size"
)

// refusalMetadata encodes id as structured-refusal metadata.
func (id LogID) refusalMetadata() map[string]string {
	return map[string]string{
		refusalKeyTenantID: id.TenantID,
		refusalKeyDatabase: id.Database,
		refusalKeyLog:      id.Log,
	}
}

// logIDFromMetadata rebuilds the LogID refusalMetadata encoded. A missing key
// leaves its field empty: the reason, not the metadata, carries the refusal.
func logIDFromMetadata(md map[string]string) LogID {
	return LogID{TenantID: md[refusalKeyTenantID], Database: md[refusalKeyDatabase], Log: md[refusalKeyLog]}
}

// Metadata encodes e as structured-refusal metadata.
func (e *LogExistsError) Metadata() map[string]string { return e.ID.refusalMetadata() }

// LogExistsFromMetadata rebuilds the *LogExistsError Metadata encoded.
func LogExistsFromMetadata(md map[string]string) *LogExistsError {
	return &LogExistsError{ID: logIDFromMetadata(md)}
}

// Metadata encodes e as structured-refusal metadata.
func (e *CheckpointExistsError) Metadata() map[string]string {
	return map[string]string{refusalKeySize: strconv.FormatUint(e.Size, 10)}
}

// CheckpointExistsFromMetadata rebuilds the *CheckpointExistsError Metadata
// encoded. The reason, not the metadata, says the size already has a
// checkpoint, so a missing or malformed size leaves Size zero rather than
// losing the classification.
func CheckpointExistsFromMetadata(md map[string]string) *CheckpointExistsError {
	return &CheckpointExistsError{Size: sizeFromMetadata(md)}
}

// Metadata encodes e as structured-refusal metadata.
func (e *StaleCheckpointError) Metadata() map[string]string {
	return map[string]string{refusalKeySize: strconv.FormatUint(e.Size, 10)}
}

// StaleCheckpointFromMetadata rebuilds the *StaleCheckpointError Metadata
// encoded. A missing or malformed size leaves Size zero.
func StaleCheckpointFromMetadata(md map[string]string) *StaleCheckpointError {
	return &StaleCheckpointError{Size: sizeFromMetadata(md)}
}

// sizeFromMetadata reads a tree size, zero when it is missing or malformed.
func sizeFromMetadata(md map[string]string) uint64 {
	size, err := strconv.ParseUint(md[refusalKeySize], 10, 64)
	if err != nil {
		return 0
	}
	return size
}

// Metadata encodes e as structured-refusal metadata.
func (e *ExpireNotAllowedError) Metadata() map[string]string { return e.ID.refusalMetadata() }

// ExpireNotAllowedFromMetadata rebuilds the *ExpireNotAllowedError Metadata
// encoded.
func ExpireNotAllowedFromMetadata(md map[string]string) *ExpireNotAllowedError {
	return &ExpireNotAllowedError{ID: logIDFromMetadata(md)}
}
