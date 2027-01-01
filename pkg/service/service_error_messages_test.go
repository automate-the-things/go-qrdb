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

package service

import (
	"errors"
	"testing"
)

func TestTenantOnboardingNotConfiguredError_Message(t *testing.T) {
	err := &TenantOnboardingNotConfiguredError{}
	want := "service: tenant onboarding is not configured on this node"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestTenantOnboardingFieldError_Message(t *testing.T) {
	err := &TenantOnboardingFieldError{Field: "admin_username"}
	want := "service: tenant onboarding request is missing admin_username"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestJoinTokenTTLOverflowError_Message(t *testing.T) {
	err := &JoinTokenTTLOverflowError{TTLSeconds: 1 << 62}
	want := "service: ttl_seconds exceeds the maximum convertible to a duration"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestClusterJoinTokenNotConfiguredError_Message(t *testing.T) {
	err := &ClusterJoinTokenNotConfiguredError{}
	want := "service: no cluster join-token store configured; enable member-side CSR join first"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestAuthFactorTenantMismatchError_Message(t *testing.T) {
	err := &AuthFactorTenantMismatchError{Requested: "globex", Context: "acme"}
	want := "service: enroll factor: requested tenant globex does not match context tenant acme"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestAuthFactorListReadError_Message(t *testing.T) {
	err := &AuthFactorListReadError{Key: "__sys:authfactor/acme/alice", Err: errors.New("sealed")}
	want := "service: list factors: read __sys:authfactor/acme/alice: sealed"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupEncryptionRequiredError_Message(t *testing.T) {
	err := &BackupEncryptionRequiredError{}
	want := "service: backups are encrypted by default (aes256); supply a key reference, or explicitly request encryption \"none\""
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupShardIntegrityError_Message(t *testing.T) {
	err := &BackupShardIntegrityError{}
	want := "service: shard ciphertext failed authentication (tampered, or belongs to a different shard/backup)"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupShardNotFoundError_Message(t *testing.T) {
	err := &BackupShardNotFoundError{BackupID: "b1", ShardID: 7}
	want := "service: shard 7 not found in backup b1"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupManifestInvalidError_Message(t *testing.T) {
	err := &BackupManifestInvalidError{BackupID: "b1"}
	want := "service: backup b1's manifest failed to authenticate"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupMetadataMismatchError_Message(t *testing.T) {
	err := &BackupMetadataMismatchError{BackupID: "b1"}
	want := "service: backup b1's stored metadata and its artifact disagree about encryption"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupVerificationFailedError_Message(t *testing.T) {
	err := &BackupVerificationFailedError{BackupID: "b1", ShardID: 3, Err: errors.New("tampered")}
	want := "service: backup b1 failed verification at shard 3, before importing any shard: tampered"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
	if !errors.Is(err, err.Err) {
		t.Fatal("Unwrap should allow errors.Is to match the underlying error")
	}
}

func TestBackupEnvelopeVersionError_Message(t *testing.T) {
	err := &BackupEnvelopeVersionError{BackupID: "b1", FormatVersion: 9}
	want := "service: backup b1's envelope format version 9 is not supported by this build"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupManifestAlgorithmError_Message(t *testing.T) {
	err := &BackupManifestAlgorithmError{BackupID: "b1", Algorithm: "rot13"}
	want := "service: backup b1's manifest names unsupported algorithm rot13"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupKeyDirNotConfiguredError_Message(t *testing.T) {
	err := &BackupKeyDirNotConfiguredError{}
	want := "service: no key directory configured for the \"software\" key-wrap provider " +
		"(set BackupServiceOption WithKeyDir, or lifecycle.Infra.KeyDir)"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestBackupPlaintextRestoreNotAllowedError_Message(t *testing.T) {
	err := &BackupPlaintextRestoreNotAllowedError{BackupID: "b1"}
	want := "service: backup b1 is stored as plaintext; restoring it requires an explicit opt-in (AllowPlaintext)"
	if err.Error() != want {
		t.Fatalf("Error(): got %q, want %q", err.Error(), want)
	}
}

func TestImportInvalidFormatError_Error(t *testing.T) {
	e := &ImportInvalidFormatError{Format: "parquet"}
	want := "service: invalid import format: parquet (expected csv, json, yaml, ndjson, archive, or auto)"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestImportMissingKeyFieldError_Error(t *testing.T) {
	e := &ImportMissingKeyFieldError{}
	want := "service: import keyField is required"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestImportInvalidValueModeError_Error(t *testing.T) {
	e := &ImportInvalidValueModeError{Mode: "row-col"}
	want := "service: invalid import valueMode: row-col (expected field or row)"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestImportMissingValueFieldError_Error(t *testing.T) {
	e := &ImportMissingValueFieldError{}
	want := "service: import valueField is required when valueMode is 'field'"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestImportParseError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("unexpected EOF")
	e := &ImportParseError{Err: cause}
	want := "service: import parse failed: unexpected EOF"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if !errors.Is(e, cause) {
		t.Fatal("expected errors.Is to match cause through Unwrap")
	}
}

func TestImportTransactionAbortedError_Error(t *testing.T) {
	e := &ImportTransactionAbortedError{Row: 7, Key: "k7", Message: "conflict"}
	want := "service: import aborted at row 7 (key=k7): conflict"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestTenantRequiredError_Error(t *testing.T) {
	e := &TenantRequiredError{Op: "CreateNamespace"}
	want := "service: tenant required for CreateNamespace: strict tenant isolation is enabled"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestRAGServiceClosedError_Error(t *testing.T) {
	e := &RAGServiceClosedError{}
	want := "service: rag service is closed"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestRAGDocumentNotFoundError_Error(t *testing.T) {
	e := &RAGDocumentNotFoundError{Namespace: "docs", ID: "doc-1"}
	want := "service: rag document not found: docs/doc-1"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestRAGIngestError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("text extract failed")
	e := &RAGIngestError{Cause: cause}
	want := "service: rag ingest failed: text extract failed"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if !errors.Is(e, cause) {
		t.Fatal("errors.Is should match cause through Unwrap")
	}
}

func TestRAGQueryError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("embedding unavailable")
	e := &RAGQueryError{Cause: cause}
	want := "service: rag query failed: embedding unavailable"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if !errors.Is(e, cause) {
		t.Fatal("errors.Is should match cause through Unwrap")
	}
}

func TestRAGDeleteError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("storage error")
	e := &RAGDeleteError{ID: "doc-42", Cause: cause}
	want := "service: rag delete failed for document doc-42: storage error"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if !errors.Is(e, cause) {
		t.Fatal("errors.Is should match cause through Unwrap")
	}
}

func TestImportArchiveError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("zip: not a valid archive")
	e := &ImportArchiveError{Err: cause}
	want := "service: import archive extraction failed: zip: not a valid archive"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if !errors.Is(e, cause) {
		t.Fatal("errors.Is should match cause through Unwrap")
	}
}

func TestBarrierManagerNotConfiguredError_Error(t *testing.T) {
	e := &BarrierManagerNotConfiguredError{}
	want := "service: database barrier manager not configured"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestCollectionInvalidCodecError_Error(t *testing.T) {
	e := &CollectionInvalidCodecError{Codec: "msgpack"}
	want := `service: invalid or unsupported storage codec: "msgpack"`
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestEmbeddingProviderRegistrationError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("dup")
	e := &EmbeddingProviderRegistrationError{Provider: "ollama", Cause: cause}
	want := "service: embedding provider registration failed: ollama: dup"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
	if !errors.Is(e, cause) {
		t.Fatal("errors.Is should match cause through Unwrap")
	}
}

func TestEmbeddingProviderNotFoundError_Error(t *testing.T) {
	e := &EmbeddingProviderNotFoundError{Provider: "openai"}
	want := "service: embedding provider not found: openai"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestEmbeddingServiceClosedError_Error(t *testing.T) {
	e := &EmbeddingServiceClosedError{}
	want := "service: embedding service is closed"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestEmbeddingProviderAlreadyRegisteredError_Error(t *testing.T) {
	e := &EmbeddingProviderAlreadyRegisteredError{Name: "openai"}
	want := "service: embedding provider already registered: openai"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}

func TestEmbeddingCloseError_ErrorAndUnwrap(t *testing.T) {
	e1 := errors.New("close err 1")
	e2 := errors.New("close err 2")
	e := &EmbeddingCloseError{Errors: []error{e1, e2}}
	got := e.Error()
	if got == "" {
		t.Fatal("expected non-empty error message")
	}
	unwrapped := e.Unwrap()
	if len(unwrapped) != 2 {
		t.Fatalf("expected 2 unwrapped errors, got %d", len(unwrapped))
	}
}

func TestShardNotLoadedError_Error(t *testing.T) {
	e := &shardNotLoadedError{ShardID: 42}
	got := e.Error()
	if got != "shard not loaded: 42" {
		t.Fatalf("got %q, want %q", got, "shard not loaded: 42")
	}
}

func TestNilPlanError_Error(t *testing.T) {
	e := &nilPlanError{}
	want := "rebalance plan must not be nil"
	if e.Error() != want {
		t.Fatalf("got %q, want %q", e.Error(), want)
	}
}
