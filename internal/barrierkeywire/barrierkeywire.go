// Copyright (c) 2025 Automate The Things, LLC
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

// Package barrierkeywire is the structured-refusal metadata of a barrier key
// provider's outcome (a refusal or an outage). The server (pkg/api/errclass)
// encodes it and the client (sdk/go/transport) decodes it; neither side
// exports the wire form, so the only public face of the outcome is the
// *seal.BarrierKeyRefusedError or *seal.BarrierKeyUnavailableError the client
// decodes.
package barrierkeywire

// Structured-refusal reasons of a barrier key provider's typed outcomes. A
// remote client rebuilds *seal.BarrierKeyRefusedError and
// *seal.BarrierKeyUnavailableError from them, so errors.Is with
// seal.ErrBarrierKeyRefused and seal.ErrBarrierKeyUnavailable, and
// seal.BarrierKeyOutcomeOf, answer on every transport as they do in-process.
const (
	// ReasonRefused names *seal.BarrierKeyRefusedError: the barrier's key
	// provider decided not to release the key.
	ReasonRefused = "BARRIER_KEY_REFUSED"
	// ReasonUnavailable names *seal.BarrierKeyUnavailableError: the
	// barrier's key provider could not answer.
	ReasonUnavailable = "BARRIER_KEY_UNAVAILABLE"
)

// keyBarrier is the metadata key naming the barrier whose key the outcome is
// about.
const keyBarrier = "barrier"

// Metadata returns the structured-refusal metadata of an outcome for barrier:
// the barrier's name and nothing else. A refusal's own reason and an outage's
// cause stay in the node's log.
func Metadata(barrier string) map[string]string {
	return map[string]string{keyBarrier: barrier}
}

// Barrier returns the barrier Metadata encoded.
func Barrier(md map[string]string) string {
	return md[keyBarrier]
}
