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

// Package seed opens and applies the signed first-boot seed (SPEC row
// firstboot-seed, docs/firstboot-seed/).
//
// A seed is one DSSE envelope whose payload is a JSON Document: the first
// tenants, each with its first Admin bound by a presented certificate or a
// CSR, and their roles, assignments and databases. Open verifies it through
// an injected Verifier (go-xkms fills the seam, `seed-signing`) under the
// node's scheme Policy before anything is written; Apply then writes it
// exactly once, all or nothing, under a cluster-wide claim.
//
// go-qrdb holds no signing or hardware code for the seed: the signature
// scheme is an opaque identifier carried inside the signed payload, and the
// Verifier decides what it means.
package seed

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
)

// PayloadType is the DSSE payloadType of a seed document. It is bound into
// the signature through the pre-authentication encoding, so an envelope
// signed for any other payload type never verifies as a seed.
const PayloadType = "application/vnd.qrdb.firstboot-seed+json"

// EnvelopeDSSE names the default (and, today, the only) envelope a seed is
// carried in.
const EnvelopeDSSE = "dsse"

// Envelope is a DSSE envelope (https://github.com/secure-systems-lab/dsse).
type Envelope struct {
	PayloadType string      `json:"payloadType"`
	Payload     string      `json:"payload"`
	Signatures  []Signature `json:"signatures"`
}

// Signature is one DSSE signature over the envelope's PAE.
type Signature struct {
	// KeyID is an optional hint naming the signing key; it is not signed.
	KeyID string `json:"keyid,omitempty"`
	// Sig is the raw signature bytes (base64 in the envelope's JSON).
	Sig []byte `json:"sig"`
}

// PAE returns the DSSE v1 pre-authentication encoding of payloadType and
// payload: the exact bytes a seed signature covers.
func PAE(payloadType string, payload []byte) []byte {
	out := make([]byte, 0, len(payloadType)+len(payload)+32)
	out = append(out, "DSSEv1 "...)
	out = strconv.AppendInt(out, int64(len(payloadType)), 10)
	out = append(out, ' ')
	out = append(out, payloadType...)
	out = append(out, ' ')
	out = strconv.AppendInt(out, int64(len(payload)), 10)
	out = append(out, ' ')
	out = append(out, payload...)
	return out
}

// Seal wraps a signed payload into the envelope's wire form. It is the
// signer-side helper a seed producer (go-quicbaas `seed`) or a test uses;
// the signing itself stays outside go-qrdb.
func Seal(payload []byte, sigs ...Signature) ([]byte, error) {
	return json.Marshal(Envelope{
		PayloadType: PayloadType,
		Payload:     base64.StdEncoding.EncodeToString(payload),
		Signatures:  sigs,
	})
}

// parseEnvelope decodes raw into an envelope and its payload bytes.
func parseEnvelope(raw []byte) (*Envelope, []byte, error) {
	var env Envelope
	if err := strictUnmarshal(raw, &env); err != nil {
		return nil, nil, &MalformedSeedError{Reason: "envelope: " + err.Error()}
	}
	if env.PayloadType != PayloadType {
		return nil, nil, &MalformedSeedError{Reason: "envelope payloadType " + strconv.Quote(env.PayloadType) + ", want " + strconv.Quote(PayloadType)}
	}
	payload, err := base64.StdEncoding.DecodeString(env.Payload)
	if err != nil {
		return nil, nil, &MalformedSeedError{Reason: "envelope payload: " + err.Error()}
	}
	if len(env.Signatures) == 0 {
		return nil, nil, &MalformedSeedError{Reason: "envelope carries no signature"}
	}
	for i, s := range env.Signatures {
		if len(s.Sig) == 0 {
			return nil, nil, &MalformedSeedError{Reason: "envelope signature " + strconv.Itoa(i) + " is empty"}
		}
	}
	return &env, payload, nil
}
