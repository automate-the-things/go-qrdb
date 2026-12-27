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

//go:build qrdb_embedded && !integration

package main

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// TestIndexListCmd_ServiceError verifies that a service error from IndexList
// is propagated.
func TestIndexListCmd_ServiceError(t *testing.T) {
	errSvc := &errorIndexListService{}
	_, err := executeIndexCmd(t, errSvc, "list")
	if err == nil {
		t.Fatal("expected error from index list when service fails")
	}
}

// TestIndexListCmd_YAMLOutput exercises the YAML output branch by setting
// the global outputFormat before executing the command.
func TestIndexListCmd_YAMLOutput(t *testing.T) {
	idxSvc := &mockIndexService{names: []string{"idx-a"}}
	oldFormat := outputFormat
	t.Cleanup(func() { outputFormat = oldFormat })
	outputFormat = "yaml"
	_, err := executeIndexCmd(t, idxSvc, "list")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// errorIndexListService returns errors from ListIndexes; all other
// methods delegate to the embedded mockIndexService.
type errorIndexListService struct {
	mockIndexService
}

func (e *errorIndexListService) ListIndexes(_ context.Context) ([]string, error) {
	return nil, errors.New("index: list failed")
}

func (e *errorIndexListService) CreateIndex(_ context.Context, _, _ string, _ index.IndexConfig) error {
	return nil
}
