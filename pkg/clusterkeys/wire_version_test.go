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

package clusterkeys_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
)

// TestWireVersionError_NamesBothSides pins the refusal text: the channel,
// both sides' wire versions and both releases, with "unknown" for what the
// peer did not name.
func TestWireVersionError_NamesBothSides(t *testing.T) {
	cases := []struct {
		name string
		err  clusterkeys.WireVersionError
		want string
	}{
		{
			name: "peer named its release and wire versions",
			err: clusterkeys.WireVersionError{
				Channel:       "replica-forwarding",
				Local:         "0.60.0-alpha",
				Peer:          "0.59.0-alpha",
				Offered:       []string{"qrdb-forward/2", "qrdb-forward/1"},
				PeerProtocols: []string{"qrdb-forward/0"},
			},
			want: "clusterkeys: replica-forwarding: no common wire version: this node (release 0.60.0-alpha) " +
				"speaks [qrdb-forward/2, qrdb-forward/1], the peer (release 0.59.0-alpha) speaks [qrdb-forward/0]",
		},
		{
			name: "peer named nothing",
			err: clusterkeys.WireVersionError{
				Channel: "quic",
				Local:   "0.60.0-alpha",
				Offered: []string{"qrdb-forward/1"},
			},
			want: "clusterkeys: quic: no common wire version: this node (release 0.60.0-alpha) " +
				"speaks [qrdb-forward/1], the peer (release unknown) speaks [unknown]",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Fatalf("Error() = %q\nwant      %q", got, tc.want)
			}
		})
	}
}
