// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
