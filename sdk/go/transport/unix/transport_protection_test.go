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

package unix

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestProtectionReport_EmbeddedOnlyRefusal: a transport that was never dialled
// refuses both protection reads by name, without network I/O.
func TestProtectionReport_EmbeddedOnlyRefusal(t *testing.T) {
	tr := &Transport{}
	refused := func(got *transport.ProtectionReport, err error, op string) {
		t.Helper()
		require.Nil(t, got)
		require.ErrorIs(t, err, transport.ErrEmbeddedOnly)
		var refusal *transport.EmbeddedOnlyError
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, op, refusal.Operation)
		require.Equal(t, "unix", refusal.Transport)
	}
	got, err := tr.TenantProtectionReport(t.Context(), "acme")
	refused(got, err, "TenantProtectionReport")
	got, err = tr.VolumePoolProtectionReport(t.Context(), "fast")
	refused(got, err, "VolumePoolProtectionReport")
}
