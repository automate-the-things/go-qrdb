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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// A capture of one tenant carries no byte of the node's audit trail, which
// records every tenant's operations. A capture of the whole node carries it.
func TestCapture_SelectedUnitsCarryNoAuditTrail(t *testing.T) {
	trail := filepath.Join(t.TempDir(), "audit.trail")
	require.NoError(t, os.WriteFile(trail, []byte("other tenant's record\n"), 0o600))
	acme := tenantSource("acme", storeWith(t, "k"))
	p := NewLocalUnitProvider(openFence(), fixedSources(acme, tenantSource("other", storeWith(t, "k"))), trail)

	selected, err := p.Capture(context.Background(), []BackupUnit{acme.Unit})
	require.NoError(t, err)
	require.Len(t, selected.Units, 1)
	require.Empty(t, selected.Audit)
	require.Zero(t, selected.AuditOffset)

	whole, err := p.Capture(context.Background(), nil)
	require.NoError(t, err)
	parts, err := decodeTrail(whole.Audit)
	require.NoError(t, err)
	require.Len(t, parts, 1)
	require.Equal(t, "other tenant's record\n", string(parts[0].data))
}

// pendingStore holds a commit that becomes readable only once it is settled,
// as the journal of the file and object-store engines does.
type pendingStore struct {
	storage.Storage
	settleErr error
}

func (s *pendingStore) SettlePending() error {
	if s.settleErr != nil {
		return s.settleErr
	}
	return s.Set([]byte("pending"), []byte("v"))
}

// A target whose only record is a durable commit still pending is not empty,
// and one whose pending commit cannot be settled is refused.
func TestCheckRestoreTargets_PendingCommitIsNotEmpty(t *testing.T) {
	errSettle := errors.New("journal unreadable")
	for name, settleErr := range map[string]error{"settled": nil, "not settled": errSettle} {
		t.Run(name, func(t *testing.T) {
			src := tenantSource("acme", &pendingStore{Storage: storeWith(t), settleErr: settleErr})
			p := NewLocalUnitProvider(openFence(), fixedSources(src), "")
			unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
			for _, err := range []error{
				p.CheckRestoreTargets(context.Background(), []BackupUnit{unit}, false),
				p.RestoreUnit(context.Background(), unit, encodeUnitParts(nil, nil, nil, nil)),
			} {
				if settleErr != nil {
					require.ErrorIs(t, err, errSettle)
					continue
				}
				var notEmpty *RestoreTargetNotEmptyError
				require.ErrorAs(t, err, &notEmpty)
			}
		})
	}
}
