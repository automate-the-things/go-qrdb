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

package protectiontest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// localClient reads the reporter in process, and spoils what it answers.
type localClient struct {
	reporter *protection.Reporter
	spoil    func(*transport.ProtectionReport, error) (*transport.ProtectionReport, error)
}

func (c localClient) answer(r *protection.Report, err error) (*transport.ProtectionReport, error) {
	if err != nil {
		return c.spoil(nil, err)
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	out := &transport.ProtectionReport{Tenant: r.Subject.Tenant, VolumePool: r.Subject.VolumePool}
	if err := json.Unmarshal(data, out); err != nil {
		return nil, err
	}
	return c.spoil(out, nil)
}

func (c localClient) TenantProtectionReport(ctx context.Context, tenantID string) (*transport.ProtectionReport, error) {
	return c.answer(c.reporter.TenantStore(ctx, tenantID))
}

func (c localClient) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	return c.answer(c.reporter.VolumePool(ctx, pool))
}

// TestCheckClient: a client that passes both reports on passes; one that
// drops a field, answers for an absent subject or fails does not.
func TestCheckClient(t *testing.T) {
	reporter, _ := NewReporter(t)
	check := func(spoil func(*transport.ProtectionReport, error) (*transport.ProtectionReport, error)) error {
		return CheckClient(t.Context(), localClient{reporter: reporter, spoil: spoil})
	}

	if err := check(func(r *transport.ProtectionReport, err error) (*transport.ProtectionReport, error) { return r, err }); err != nil {
		t.Fatalf("whole reports: %v", err)
	}

	var mismatch *MismatchError
	err := check(func(r *transport.ProtectionReport, err error) (*transport.ProtectionReport, error) {
		if r != nil {
			r.VolumeCipher = ""
		}
		return r, err
	})
	if !errors.As(err, &mismatch) || mismatch.Want.VolumeCipher != cipher || err.Error() == "" {
		t.Fatalf("report without its cipher: %v, want MismatchError", err)
	}

	err = check(func(r *transport.ProtectionReport, _ error) (*transport.ProtectionReport, error) { return r, nil })
	if !errors.Is(err, ErrAbsentAnswered) {
		t.Fatalf("absent subject answered: %v, want ErrAbsentAnswered", err)
	}

	failed := errors.New("connection lost")
	err = check(func(*transport.ProtectionReport, error) (*transport.ProtectionReport, error) { return nil, failed })
	if !errors.Is(err, failed) {
		t.Fatalf("failing client: %v, want its error", err)
	}
}
