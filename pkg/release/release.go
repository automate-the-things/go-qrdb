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

// Package release names the Semantic Versioning 2.0.0 release a qrdbd
// binary was built as, and decides which peer releases it accepts.
//
// A node announces its release to its peers (cluster enrolment and the
// cluster membership record) and refuses a peer whose release is not
// adjacent to its own (SPEC row rolling-upgrades, engineering note Q1) with
// a typed *GapError that names both versions.
package release

import (
	"runtime/debug"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/mod/module"

	"github.com/jeremyhahn/go-qrdb/pkg/release/internal/overridestore"
)

// Dev is the release of a development build: a binary with no version stamp
// whose module build info names no released go-qrdb (a go test or go run
// build of this tree, a build of an untagged commit (pseudo-version) or of a
// modified checkout (+dirty), or an embedder that replaces go-qrdb with a
// local checkout).
const Dev = "dev"

// modulePath is the go-qrdb module an embedding application depends on.
const modulePath = "github.com/jeremyhahn/go-qrdb"

// version is stamped at link time with
//
//	-X github.com/jeremyhahn/go-qrdb/pkg/release.version=<VERSION>
//
// by the Makefile and the Dockerfile from the repository's VERSION file.
var version = Dev

// override is the release a test installed (releasetest.Set or
// SetForTesting), or nil: the storage both share, which only release and
// releasetest can import.
var override = &overridestore.Release

// isTestBinary is testing.Testing, replaced by the test of SetForTesting's
// refusal outside a test binary.
var isTestBinary = testing.Testing

// readBuildInfo is debug.ReadBuildInfo, replaced by tests.
var readBuildInfo = debug.ReadBuildInfo

// Version returns the release this binary was built as: the link stamp,
// which always wins; else, for a qrdbd installed with go install at a
// version, go-qrdb's main module version; else, for an application
// embedding go-qrdb as a module dependency, that dependency's SemVer module
// version (its replacement's, when replaced by another module version);
// else Dev. A local-path replacement, a (devel) version, a pseudo-version
// and a +dirty build name no release and stay Dev.
func Version() string {
	if v := override.Load(); v != nil {
		return *v
	}
	if version != Dev {
		return version
	}
	if v, ok := moduleVersion(); ok {
		return v
	}
	return Dev
}

// moduleVersion returns go-qrdb's release from the build info: from the
// main module when the binary is go-qrdb itself (go install
// github.com/jeremyhahn/go-qrdb/cmd/qrdbd@<version>, whose Deps never list
// go-qrdb), else from the go-qrdb dependency of an embedding application.
func moduleVersion() (string, bool) {
	bi, ok := readBuildInfo()
	if !ok || bi == nil {
		return "", false
	}
	if bi.Main.Path == modulePath {
		return moduleRelease(&bi.Main)
	}
	for _, dep := range bi.Deps {
		if dep == nil || dep.Path != modulePath {
			continue
		}
		return moduleRelease(dep)
	}
	return "", false
}

// moduleRelease returns the release a module version names, following a
// replacement. An empty or (devel) version, a pseudo-version (an untagged
// commit), a +dirty build (a modified checkout) and an unparsable version
// name no release.
func moduleRelease(m *debug.Module) (string, bool) {
	if m.Replace != nil {
		m = m.Replace
	}
	v := m.Version
	if v == "" || v == "(devel)" || module.IsPseudoVersion(v) || strings.HasSuffix(v, "+dirty") {
		return "", false
	}
	if _, ok := parse(v); !ok {
		return "", false
	}
	return strings.TrimPrefix(v, "v"), true
}

// SetForTesting makes Version return v until the returned restore function
// runs. It exists for tests in other packages that exercise a stamped
// release (a go test binary is unstamped, so it is Dev). Outside a go test
// binary it panics, so no production binary can change its own release; it
// is safe for concurrent use with Version.
//
// New tests use releasetest.Set, which keeps the setter out of the package
// a production binary links; SetForTesting is removed once its last callers
// move there. Both install the same release.
func SetForTesting(v string) (restore func()) {
	if !isTestBinary() {
		panic("release: SetForTesting called outside a test binary")
	}
	old := override.Swap(&v)
	return func() { override.Store(old) }
}

// semver is the major.minor.patch core of a Semantic Versioning 2.0.0
// version. Pre-release and build metadata are validated and dropped: they
// play no part in adjacency.
type semver struct {
	major, minor, patch uint64
}

// parse reads a Semantic Versioning 2.0.0 version, with an optional leading
// "v". It reports false for anything else.
func parse(s string) (semver, bool) {
	s = strings.TrimPrefix(s, "v")
	if i := strings.IndexByte(s, '+'); i >= 0 {
		if !validIdents(s[i+1:], false) {
			return semver{}, false
		}
		s = s[:i]
	}
	if i := strings.IndexByte(s, '-'); i >= 0 {
		if !validIdents(s[i+1:], true) {
			return semver{}, false
		}
		s = s[:i]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return semver{}, false
	}
	var nums [3]uint64
	for i, p := range parts {
		if !numeric(p) || (len(p) > 1 && p[0] == '0') {
			return semver{}, false
		}
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil {
			return semver{}, false
		}
		nums[i] = n
	}
	return semver{major: nums[0], minor: nums[1], patch: nums[2]}, true
}

// validIdents reports whether s is a non-empty dot-separated list of
// non-empty [0-9A-Za-z-] identifiers; for pre-release identifiers a numeric
// identifier must not carry a leading zero.
func validIdents(s string, preRelease bool) bool {
	if s == "" {
		return false
	}
	for _, id := range strings.Split(s, ".") {
		if id == "" {
			return false
		}
		for _, c := range id {
			if (c < '0' || c > '9') && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && c != '-' {
				return false
			}
		}
		if preRelease && numeric(id) && len(id) > 1 && id[0] == '0' {
			return false
		}
	}
	return true
}

func numeric(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// lastMinor declares, for each major M whose successor M+1 has shipped, the
// last minor release of M: the only minor of M that may run in one cluster
// with (M+1).0. It is release data, extended by the release that cuts a new
// major. No major boundary has shipped yet (every release so far is 0.y), so
// it is empty and every cross-major pair is refused until one is declared.
var lastMinor = map[uint64]uint64{}

// Adjacent reports whether releases a and b may run in one cluster
// (engineering note Q1): the same major.minor with any patch levels;
// consecutive minor releases within one major (0.y and 0.(y+1) included);
// and the last minor of major M, as declared in lastMinor, with the first
// minor, (M+1).0, of the next major, in either direction. An undeclared major
// boundary is refused. Pre-release and build metadata are ignored. A version
// that is not Semantic Versioning 2.0.0 is adjacent to nothing.
func Adjacent(a, b string) bool {
	return adjacent(a, b, lastMinor)
}

// adjacent is Adjacent against the given major-boundary table.
func adjacent(a, b string, last map[uint64]uint64) bool {
	x, okA := parse(a)
	y, okB := parse(b)
	if !okA || !okB {
		return false
	}
	if x.major > y.major || (x.major == y.major && x.minor > y.minor) {
		x, y = y, x
	}
	switch {
	case x.major == y.major:
		return y.minor-x.minor <= 1
	case y.major == x.major+1:
		m, declared := last[x.major]
		return declared && x.minor == m && y.minor == 0
	default:
		return false
	}
}

// Check decides whether this binary accepts a peer announcing release peer
// on channel. It returns nil when the releases are Adjacent, or when this
// binary (the local side) is Dev: an unstamped go test or go run build
// carries no release and judges no peer. The exemption is local only: a
// released binary refuses a Dev, empty or unparsable peer version with a
// *GapError naming the channel and both versions, as it refuses any peer
// release that is not Adjacent.
func Check(channel, peer string) error {
	local := Version()
	// Only a development build is exempt: a released node refuses a
	// development or unparsable peer.
	if local == Dev || Adjacent(local, peer) {
		return nil
	}
	return &GapError{Channel: channel, Local: local, Peer: peer}
}
