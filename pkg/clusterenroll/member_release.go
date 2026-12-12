// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clusterenroll

import (
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// JoinReleaseHTTPPath is the REST path a joiner reads the member's release
// from (GET, answered with a JSON JoinHello) before it posts its token to
// JoinHTTPPath.
const JoinReleaseHTTPPath = JoinHTTPPath + "/release"

// JoinHello is the member's release (rolling-upgrades clauses (1) and (3)),
// which the joiner reads before it sends its token. On the Noise and P-256
// carriers it is the member's answer to a JoinRequest with ReleaseProbe set,
// on a connection of its own (each suite's transport carries one frame each
// way); on HTTPS it is the answer to JoinReleaseHTTPPath. The joiner checks
// it first, so a member outside the joiner's set never sees the token and
// never signs a leaf the joiner would then refuse.
type JoinHello struct {
	ReleaseVersion string `json:"release_version"`
}

// MemberHello returns this member's JoinHello, encoded.
func MemberHello() []byte {
	b, _ := json.Marshal(JoinHello{ReleaseVersion: release.Version()})
	return b
}

// checkMemberHello decodes a member's JoinHello and checks its release
// against the joiner's (checkMemberRelease).
func checkMemberHello(b []byte) error {
	var h JoinHello
	if err := json.Unmarshal(b, &h); err != nil {
		return &FetchError{Method: "join", Err: err}
	}
	return checkMemberRelease(h.ReleaseVersion)
}

// checkMemberRelease refuses a member whose release is not adjacent to the
// joiner's, or that announced none, with the typed *release.GapError naming
// both. A development joiner is exempt, as release.Check exempts a
// development node; a released joiner refuses a development member.
func checkMemberRelease(member string) error {
	local := joinerRelease()
	if local == release.Dev || release.Adjacent(local, member) {
		return nil
	}
	return &release.GapError{Channel: enrollmentChannel, Local: local, Peer: member}
}
