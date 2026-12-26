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

package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

func TestDatabaseUpdateCompaction_Command(t *testing.T) {
	svc := newRealCLIDatabaseService(t)
	if _, err := executeDatabaseCmd(t, svc, "create", "events", "--backend", "memory"); err != nil {
		t.Fatalf("create error: %v", err)
	}

	output, err := executeDatabaseCmd(t, svc, "update-compaction", "events", "--mode", "revision", "--retain-revisions", "100")
	if err != nil {
		t.Fatalf("update-compaction error: %v", err)
	}
	if !strings.Contains(output, "Mode:     revision") || !strings.Contains(output, "100 revisions") {
		t.Fatalf("output missing the policy: %q", output)
	}

	output, err = executeDatabaseCmd(t, svc, "update-compaction", "events", "--mode", "period", "--retain-period", "24h")
	if err != nil {
		t.Fatalf("update-compaction(period) error: %v", err)
	}
	if !strings.Contains(output, "24h0m0s") {
		t.Fatalf("output missing the period: %q", output)
	}
	info, err := svc.GetForTenant(context.Background(), "events")
	if err != nil || info.Compaction == nil || info.Compaction.RetainDuration().Hours() != 24 {
		t.Fatalf("stored policy = %+v, %v", info.Compaction, err)
	}

	_, err = executeDatabaseCmd(t, svc, "update-compaction", "events", "--mode", "revision")
	var invalid *compaction.InvalidPolicyError
	if !errors.As(err, &invalid) {
		t.Fatalf("revision without a count = %v, want *InvalidCompactionPolicyError", err)
	}

	if _, err := executeDatabaseCmd(t, svc, "update-compaction", "events"); err == nil {
		t.Fatal("update-compaction without --mode must fail")
	}

	output, err = executeDatabaseCmd(t, svc, "update-compaction", "events", "--mode", "off")
	if err != nil || strings.Contains(output, "Compaction:") {
		t.Fatalf("turning it off = %q, %v", output, err)
	}
}

// A database whose policy could not be read is shown with the rest of its
// information and the policy marked unavailable -- never as off.
func TestDatabaseInfo_CompactionUnavailable(t *testing.T) {
	dbSvc := &fnDatabaseService{
		getFn: func(name string) (*database.DatabaseInfo, error) {
			return &database.DatabaseInfo{Name: name, Backend: "pebble", Status: "open", CompactionUnavailable: true}, nil
		},
	}
	output, err := executeDatabaseCmd(t, dbSvc, "info", "events")
	if err != nil {
		t.Fatalf("database info: %v", err)
	}
	if !strings.Contains(output, "Name:") || !strings.Contains(output, "Compaction: unavailable") {
		t.Fatalf("output = %q; want the database and its policy marked unavailable", output)
	}
}
