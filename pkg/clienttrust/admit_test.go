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

package clienttrust

import (
	"context"
	"crypto/x509"
	"testing"
)

// TestPool_Admit_TrustsTheCommittedCABeforeAnyRebuild is the tenant create
// on a node whose storage is too slow to rebuild before the answer: the CA
// the create committed is admitted without a read, so the next handshake
// admits a certificate under it, while a CA nobody committed stays refused.
func TestPool_Admit_TrustsTheCommittedCABeforeAnyRebuild(t *testing.T) {
	firstPEM, _ := genCAPEM(t)
	calls := 0
	pool, cfg := settlePool(t, &fakeCertProvider{pems: [][]byte{firstPEM}, callCounts: &calls}, true)
	before := calls

	_, committed := genCAPEM(t)
	_, unknown := genCAPEM(t)
	assertNotTrustedByConnection(t, getConfigForClient(t, cfg), committed)

	if !pool.Admit(committed) {
		t.Fatal("Admit refused a CA over a snapshot that grants widening")
	}
	assertTrustedByConnection(t, getConfigForClient(t, cfg), committed)
	assertNotTrustedByConnection(t, getConfigForClient(t, cfg), unknown)
	if calls != before {
		t.Errorf("Admit read Key B %d times, want 0", calls-before)
	}
	if !pool.Admit(committed) {
		t.Error("a second Admit of the same CA reported it absent")
	}
}

// TestPool_AdmitAnchors_WidensButNeverAsKeyB is the bring-your-own-CA
// tenant create: the anchors it committed are trusted by the next handshake
// with no read, but only as widening -- they never count as a Key B tenant
// CA, so they never reach the cluster-CA exemption -- while an anchor nobody
// committed stays refused.
func TestPool_AdmitAnchors_WidensButNeverAsKeyB(t *testing.T) {
	firstPEM, _ := genCAPEM(t)
	calls := 0
	pool, cfg := settlePool(t, &fakeCertProvider{pems: [][]byte{firstPEM}, callCounts: &calls}, true)
	before := calls

	_, anchorA := genCAPEM(t)
	_, anchorB := genCAPEM(t)
	_, unknown := genCAPEM(t)
	assertNotTrustedByConnection(t, getConfigForClient(t, cfg), anchorA)

	if !pool.AdmitAnchors([]*x509.Certificate{anchorA, anchorB}) {
		t.Fatal("AdmitAnchors refused anchors over a snapshot that grants widening")
	}
	assertTrustedByConnection(t, getConfigForClient(t, cfg), anchorA)
	assertTrustedByConnection(t, getConfigForClient(t, cfg), anchorB)
	assertNotTrustedByConnection(t, getConfigForClient(t, cfg), unknown)
	if pool.isRegisteredKeyBCA(anchorA) || pool.isRegisteredKeyBCA(anchorB) {
		t.Error("an admitted trust anchor counts as a Key B tenant CA")
	}
	if calls != before {
		t.Errorf("AdmitAnchors read Key B %d times, want 0", calls-before)
	}
	if pool.AdmitAnchors(nil) {
		t.Error("AdmitAnchors accepted no anchors")
	}
}

// TestPool_Admit_GrantsNothingWithoutWidening: a snapshot that withholds
// trust (here a rebuild still pending) is not widened by one certificate.
func TestPool_Admit_GrantsNothingWithoutWidening(t *testing.T) {
	firstPEM, _ := genCAPEM(t)
	pool, cfg := settlePool(t, &fakeCertProvider{pems: [][]byte{firstPEM}}, false)
	_, committed := genCAPEM(t)

	if pool.Admit(committed) {
		t.Fatal("Admit widened a snapshot that grants no widening")
	}
	if got := getConfigForClient(t, cfg); got.VerifyConnection != nil {
		t.Error("the handshake widened after a refused Admit")
	}
	if pool.Admit(nil) {
		t.Error("Admit accepted a nil certificate")
	}
}

// TestPool_Refresh_LosingToALaterRebuildIsDone pins the second half of the
// tenant create's promise on a slow node: a Refresh whose result loses to a
// rebuild that began reading after it did has its answer -- that rebuild
// read every change the caller made -- and returns at once instead of
// building again until refreshTimeout runs out.
func TestPool_Refresh_LosingToALaterRebuildIsDone(t *testing.T) {
	oldPEM, _ := genCAPEM(t)
	newPEM, newCert := genCAPEM(t)
	stepped := &steppedCertProvider{
		fakeCertProvider: &fakeCertProvider{},
		reads:            make(chan chan [][]byte),
	}
	pool, cfg := settlePool(t, stepped.fakeCertProvider, false)
	pool.SetKeyBProvider(stepped)

	first := make(chan error, 1)
	go func() { first <- pool.Refresh(context.Background()) }()
	replyFirst := <-stepped.reads

	second := make(chan error, 1)
	go func() { second <- pool.Refresh(context.Background()) }()
	replySecond := <-stepped.reads
	replySecond <- [][]byte{oldPEM, newPEM}
	if err := <-second; err != nil {
		t.Fatalf("the later Refresh: %v", err)
	}

	replyFirst <- [][]byte{oldPEM}
	select {
	case err := <-first:
		if err != nil {
			t.Fatalf("the Refresh that lost to a later rebuild: %v", err)
		}
	case reply := <-stepped.reads:
		close(reply)
		t.Fatal("the Refresh that lost to a later rebuild read the store again")
	}
	assertTrustedByConnection(t, getConfigForClient(t, cfg), newCert)
	if got := pool.snapshot.Load(); got == nil || len(got.extra) == 0 {
		t.Fatalf("published snapshot = %+v, want the later rebuild's", got)
	}
}
