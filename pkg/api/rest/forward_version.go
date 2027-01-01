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

package rest

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// headerForwardRelease and headerForwardWire carry, on every request a node
// forwards to its leader, the forwarding node's release (release.Version())
// and its replica-forwarding wire version (forward.WireVersion). Rolling
// upgrades clauses (2) and (3) (docs/SPEC.md, rolling-upgrades): the leader
// checks both on every forward, whether or not the request carries a signed
// on-behalf assertion. With authentication disabled a forward carries no
// assertion, so the versions signed into one are not there to check.
const (
	headerForwardRelease = "X-Qrdb-Forward-Release"
	headerForwardWire    = "X-Qrdb-Forward-Wire"
)

// releaseChannelReplicaForwarding names the forwarding channel in a release
// or wire-version refusal; it is the channel the on-behalf check names.
const releaseChannelReplicaForwarding = "replica-forwarding"

// isNodeForward reports whether r carries the forward marker: any of the
// headers forwardToLeader sets. A request carrying one is a forward and is
// checked as one; a client gains nothing by sending one, because the check
// only refuses.
func isNodeForward(r *http.Request) bool {
	return r.Header.Get(headerForwardHops) != "" ||
		r.Header.Get(headerForwardRelease) != "" ||
		r.Header.Get(headerForwardWire) != ""
}

// forwardVersionGate refuses a forward from a node outside this node's
// supported set before authentication or any handler runs: a wire version
// this node does not speak, or none, with 426 and the typed
// *clusterkeys.WireVersionError; a release that is not adjacent to this
// node's, or none, with 409 and the typed *release.GapError. Both name the
// two versions. A request without the forward marker passes untouched.
func forwardVersionGate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isNodeForward(r) {
			if err := checkForwardVersions(r); err != nil {
				writeForwardVersionRefusal(w, err)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// checkForwardVersions checks the wire version, then the release, that a
// forward announces in its headers.
func checkForwardVersions(r *http.Request) error {
	peerRelease := r.Header.Get(headerForwardRelease)
	wire := r.Header.Get(headerForwardWire)
	if !forward.SpeaksWireVersion(wire) {
		werr := &clusterkeys.WireVersionError{
			Channel: releaseChannelReplicaForwarding,
			Local:   release.Version(),
			Peer:    peerRelease,
			Offered: append([]string(nil), forward.WireVersions...),
		}
		if wire != "" {
			werr.PeerProtocols = []string{wire}
		}
		slog.Warn("rest: refused a forward with no common wire version",
			"error", werr.Error(), "forwarded_by", r.Header.Get(headerForwardedBy))
		return werr
	}
	if err := release.Check(releaseChannelReplicaForwarding, peerRelease); err != nil {
		slog.Warn("rest: refused a forward across a release gap",
			"error", err.Error(), "forwarded_by", r.Header.Get(headerForwardedBy))
		return err
	}
	return nil
}

// writeForwardVersionRefusal answers a refused forward: 426 for a wire
// version, 409 for a release gap.
func writeForwardVersionRefusal(w http.ResponseWriter, err error) {
	var wireErr *clusterkeys.WireVersionError
	if errors.As(err, &wireErr) {
		writeWireVersionRefusal(w, err)
		return
	}
	// Anything else, a *release.GapError among them, goes through
	// pkg/api/errclass: a release gap is FailedPrecondition, 409.
	writeErrorJSON(w, mapHTTPError(err), err)
}

// writeWireVersionRefusal answers a forward with no common wire version:
// 426 Upgrade Required with the Upgrade header naming this node's
// forwarding wire version, the replica-forwarding contract of
// docs/rolling-upgrades/engineering.md. err carries the
// *clusterkeys.WireVersionError; no errclass class answers 426.
func writeWireVersionRefusal(w http.ResponseWriter, err error) {
	w.Header().Set("Upgrade", forward.WireVersion)
	writeErrorJSON(w, http.StatusUpgradeRequired, err)
}

// setForwardVersions stamps a forward with this node's release and wire
// version, replacing whatever the client sent.
func setForwardVersions(h http.Header) {
	h.Set(headerForwardRelease, release.Version())
	h.Set(headerForwardWire, forward.WireVersion)
}
