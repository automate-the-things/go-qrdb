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

package forward

import (
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
)

// SignedVersions returns the wire and release versions a cluster peer
// announced in its forward assertion, once the presenter is a cluster node
// and the assertion's signature verifies against peerCert's key. It reads
// neither the request body nor the binding, so a receiver can refuse a wire
// version it does not speak before the body is read (SPEC row
// rolling-upgrades clause (2)). ok is false when any of those checks fails;
// the caller then runs the full Verify, which reports the failure. A true ok
// is not authentication: expiry, binding and node-id are checked by Verify.
func SignedVersions(assertionB64, sigB64 string, peerCert *x509.Certificate) (wireVersion, releaseVersion string, ok bool) {
	if peerCert == nil {
		return "", "", false
	}
	if _, err := ClusterPeer(peerCert, ""); err != nil {
		return "", "", false
	}
	raw, err := base64.StdEncoding.DecodeString(assertionB64)
	if err != nil {
		return "", "", false
	}
	sig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil {
		return "", "", false
	}
	pub, isECDSA := peerCert.PublicKey.(*ecdsa.PublicKey)
	if !isECDSA {
		return "", "", false
	}
	digest := sha256.Sum256(raw)
	if !ecdsa.VerifyASN1(pub, digest[:], sig) {
		return "", "", false
	}
	var a struct {
		WireVersion    string `json:"wire_version"`
		ReleaseVersion string `json:"release_version"`
	}
	if err := json.Unmarshal(raw, &a); err != nil {
		return "", "", false
	}
	return a.WireVersion, a.ReleaseVersion, true
}
