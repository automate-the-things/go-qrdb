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

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// deleteRecordingFactorSvc records the Delete it receives and answers with
// err.
type deleteRecordingFactorSvc struct {
	mockUserAuthFactorSvc
	factorID string
	force    bool
	err      error
}

func (m *deleteRecordingFactorSvc) Delete(_ context.Context, factorID string, force bool) error {
	m.factorID, m.force = factorID, force
	return m.err
}

func TestHandleUserAuthFactorDelete_Success(t *testing.T) {
	svc := &deleteRecordingFactorSvc{}
	srv := NewServer(nil, nil, "localhost:0", WithUserAuthFactorService(svc))
	payload, _ := json.Marshal(quicUserFactorDeleteRequest{FactorID: "f1", Force: true})
	resp, err := srv.handleUserAuthFactorDelete(context.Background(), payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out map[string]string
	if err := json.Unmarshal(resp, &out); err != nil || out["status"] != "deleted" {
		t.Fatalf("response = %s (%v), want status deleted", resp, err)
	}
	if svc.factorID != "f1" || !svc.force {
		t.Fatalf("service saw (%q, %v), want (f1, true)", svc.factorID, svc.force)
	}
}

func TestHandleUserAuthFactorDelete_ServiceError(t *testing.T) {
	svc := &deleteRecordingFactorSvc{err: &auth.FactorRevokedError{FactorID: "f1"}}
	srv := NewServer(nil, nil, "localhost:0", WithUserAuthFactorService(svc))
	payload, _ := json.Marshal(quicUserFactorDeleteRequest{FactorID: "f1"})
	if _, err := srv.handleUserAuthFactorDelete(context.Background(), payload); !errors.Is(err, auth.ErrFactorRevoked) {
		t.Fatalf("want ErrFactorRevoked, got %v", err)
	}
}

func TestHandleUserAuthFactorDelete_NilService(t *testing.T) {
	srv := NewServer(nil, nil, "localhost:0")
	payload, _ := json.Marshal(quicUserFactorDeleteRequest{FactorID: "f1"})
	_, err := srv.handleUserAuthFactorDelete(context.Background(), payload)
	var snc *ServiceNotConfiguredError
	if !errors.As(err, &snc) {
		t.Fatalf("expected ServiceNotConfiguredError, got %T", err)
	}
}

func TestHandleUserAuthFactorDelete_BadPayload(t *testing.T) {
	srv := NewServer(nil, nil, "localhost:0", WithUserAuthFactorService(&deleteRecordingFactorSvc{}))
	_, err := srv.handleUserAuthFactorDelete(context.Background(), []byte("{bad"))
	var ue *UnmarshalError
	if !errors.As(err, &ue) {
		t.Fatalf("expected UnmarshalError, got %T", err)
	}
}
