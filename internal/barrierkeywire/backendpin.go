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

package barrierkeywire

// Structured-refusal reasons of an unseal request's backend PIN. A remote
// client rebuilds the typed error from the reason alone; neither carries
// metadata, and the receiver's own error stays in the node.
const (
	// ReasonBackendPinUnsupported names *seal.BackendPinUnsupportedError.
	ReasonBackendPinUnsupported = "BACKEND_PIN_UNSUPPORTED"
	// ReasonBackendPinRefused names *seal.BackendPinRefusedError.
	ReasonBackendPinRefused = "BACKEND_PIN_REFUSED"
)
