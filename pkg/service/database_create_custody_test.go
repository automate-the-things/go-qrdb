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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestBoundedCreate_ExpiredDeadline pins which error a create returns once
// the service's deadline has passed: the missing-custody refusal as it is,
// every other error as the retryable timeout.
func TestBoundedCreate_ExpiredDeadline(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)
	WithDatabaseCreateTimeout(time.Millisecond)(svc)
	run := func(stepErr error) error {
		_, err := svc.boundedCreate(context.Background(), "vault", func(ctx context.Context) (*database.DatabaseInfo, error) {
			<-ctx.Done()
			return nil, stepErr
		})
		return err
	}

	custody := &database.ShamirCustodyNotConfiguredError{Name: "vault"}
	if err := run(custody); err != error(custody) {
		t.Errorf("custody refusal past the deadline = %v (%T), want it unchanged", err, err)
	}
	for _, stepErr := range []error{context.DeadlineExceeded, errors.New("step cut short")} {
		var timeoutErr *DatabaseCreateTimeoutError
		if err := run(stepErr); !errors.As(err, &timeoutErr) || !errors.Is(err, stepErr) {
			t.Errorf("%v past the deadline = %v (%T), want *DatabaseCreateTimeoutError wrapping it", stepErr, err, err)
		}
	}
}

// TestCreate_ShamirWithoutCustody_ExpiredDeadline drives both create paths,
// the system tenant's and a tenant's, past their deadline on a node with no
// share-holder custody: the caller gets the permanent refusal, not a timeout
// to retry, and no database is left.
func TestCreate_ShamirWithoutCustody_ExpiredDeadline(t *testing.T) {
	for name, create := range map[string]func(*DatabaseService, database.DatabaseConfig) error{
		"system": func(s *DatabaseService, cfg database.DatabaseConfig) error {
			_, err := s.CreateWithCredentials(context.Background(), cfg, seal.Credentials{})
			return err
		},
		"tenant": func(s *DatabaseService, cfg database.DatabaseConfig) error {
			_, err := s.CreateForTenantWithCredentials(tenantCtx("acme"), cfg, seal.Credentials{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			svc, mgr := newTestDatabaseServiceWithBarrier(t)
			WithDatabaseCreateTimeout(time.Nanosecond)(svc)
			err := create(svc, database.DatabaseConfig{
				Name: "vault", Backend: database.BackendPebble, DataDir: t.TempDir(),
				Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModeShamir, SharesRequired: 2, SharesTotal: 3},
			})
			var custodyErr *database.ShamirCustodyNotConfiguredError
			if !errors.As(err, &custodyErr) {
				t.Fatalf("create = %v (%T), want *database.ShamirCustodyNotConfiguredError", err, err)
			}
			var timeoutErr *DatabaseCreateTimeoutError
			if errors.As(err, &timeoutErr) {
				t.Fatalf("create = %v, want the refusal, not the retryable timeout", err)
			}
			if _, getErr := mgr.Get("vault"); getErr == nil {
				t.Error("the refused create left the database behind")
			}
		})
	}
}
