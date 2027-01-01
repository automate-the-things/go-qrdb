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

package peerstanding

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

func TestEvaluate_EveryReason(t *testing.T) {
	const (
		self   = "thumbprint-self"
		maxAge = 5 * time.Minute
	)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	fresh := now.Add(-time.Minute)

	cases := []struct {
		name    string
		verdict *auth.PeerAttestation
		want    *Refusal
	}{
		{name: "fresh passing verdict",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: fresh, Passed: true}},
		{name: "evidence exactly at the bound",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: now.Add(-maxAge), Passed: true}},
		{name: "evidence collected now",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: now, Passed: true}},
		{name: "no verdict",
			want: &Refusal{Reason: ReasonNoVerdict}},
		{name: "another peer's evidence",
			verdict: &auth.PeerAttestation{PeerThumbprint: "thumbprint-other", CollectedAt: fresh, Passed: true, Reason: "r"},
			want:    &Refusal{Reason: ReasonPeerMismatch, SecurityRelevant: true, Detail: "r"}},
		{name: "no collection time",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, Passed: true, Reason: "r"},
			want:    &Refusal{Reason: ReasonNoEvidence, Detail: "r"}},
		{name: "evidence from the future",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: now.Add(time.Nanosecond), Passed: true, Reason: "r"},
			want:    &Refusal{Reason: ReasonEvidenceFromFuture, SecurityRelevant: true, Detail: "r"}},
		{name: "evidence just past the bound",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: now.Add(-maxAge - time.Second), Passed: true, Reason: "r"},
			want:    &Refusal{Reason: ReasonEvidenceStale, Detail: "evidence age 5m1s exceeds 5m0s"}},
		{name: "rejected for absence",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: fresh, Failure: auth.PeerAttestationFailureAbsence, Reason: "r"},
			want:    &Refusal{Reason: ReasonStateRejected, Detail: "r"}},
		{name: "rejected cryptographically",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: fresh, Failure: auth.PeerAttestationFailureCryptographic, Reason: "r"},
			want:    &Refusal{Reason: ReasonStateRejected, SecurityRelevant: true, Detail: "r"}},
		{name: "passed and names a failure",
			verdict: &auth.PeerAttestation{PeerThumbprint: self, CollectedAt: fresh, Passed: true, Failure: auth.PeerAttestationFailureCryptographic, Reason: "r"},
			want:    &Refusal{Reason: ReasonInconsistentVerdict, Detail: "r"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Evaluate(tc.verdict, self, now, maxAge)
			if tc.want == nil {
				if got != nil {
					t.Fatalf("Evaluate = %+v, want standing", *got)
				}
				return
			}
			if got == nil {
				t.Fatalf("Evaluate = standing, want %+v", *tc.want)
			}
			if *got != *tc.want {
				t.Fatalf("Evaluate = %+v, want %+v", *got, *tc.want)
			}
		})
	}
}
