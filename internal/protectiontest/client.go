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
	"errors"
	"fmt"
	"reflect"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// absent names a tenant and a pool the reporter does not know.
const absent = "absent"

// ErrAbsentAnswered is returned by CheckClient when a client reports on a
// tenant or a pool that is not there.
var ErrAbsentAnswered = errors.New("protectiontest: the client reported on an absent subject")

// MismatchError is returned by CheckClient when a report lost something on
// the way.
type MismatchError struct {
	Got, Want *transport.ProtectionReport
}

func (e *MismatchError) Error() string {
	return fmt.Sprintf("protectiontest: report = %+v, want %+v", e.Got, e.Want)
}

// Client is the part of an SDK client that reads protection reports.
type Client interface {
	TenantProtectionReport(ctx context.Context, tenantID string) (*transport.ProtectionReport, error)
	VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error)
}

// CheckClient reads both reports through c, which is connected to a server
// that answers from NewReporter. It returns nil when both arrive whole and an
// absent tenant and an absent pool are errors.
func CheckClient(ctx context.Context, c Client) error {
	encrypted := true
	for _, read := range []struct {
		call    func(context.Context, string) (*transport.ProtectionReport, error)
		subject string
		want    *transport.ProtectionReport
	}{
		{c.TenantProtectionReport, Tenant, &transport.ProtectionReport{
			Tenant: Tenant, NodeID: node,
			Barrier: transport.BarrierProtection{
				Scope: "tenant/" + Tenant, Strategy: "passphrase", KeyRef: keyRef, Custody: "owner",
			},
			RaftLog:     &transport.RaftLogProtection{Encrypted: true},
			Credentials: &transport.CredentialProtection{Backend: "local", Provider: "go-qrdb", Custody: "platform"},
		}},
		{c.VolumePoolProtectionReport, Pool, &transport.ProtectionReport{
			VolumePool: Pool, NodeID: node,
			Barrier: transport.BarrierProtection{
				Scope: "node", Strategy: "passphrase", Custody: "owner", OpenedBy: "credential",
			},
			Encrypted: &encrypted, VolumeCipher: cipher,
		}},
	} {
		got, err := read.call(ctx, read.subject)
		if err != nil {
			return fmt.Errorf("report on %s: %w", read.subject, err)
		}
		if !reflect.DeepEqual(got, read.want) {
			return &MismatchError{Got: got, Want: read.want}
		}
		if got, err := read.call(ctx, absent); err == nil || got != nil {
			return ErrAbsentAnswered
		}
	}
	return nil
}
