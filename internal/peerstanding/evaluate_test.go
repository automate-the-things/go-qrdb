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
