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
	"errors"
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

// TestPool_Refresh_ANotifyBetweenPassesIsNotSettledByAnOlderRead pins the
// multi-pass case of a Refresh that loses its swap: a change announced
// after its first pass began is settled only by a snapshot read after that
// change, never by one that merely finished later. Here a concurrent
// rebuild that read before the announcement wins the second pass's swap;
// the Refresh must build again rather than settle the announcement on it.
func TestPool_Refresh_ANotifyBetweenPassesIsNotSettledByAnOlderRead(t *testing.T) {
	oldPEM, _ := genCAPEM(t)
	newPEM, newCert := genCAPEM(t)
	stepped := &erringSteppedCertProvider{reads: make(chan chan stepReply)}
	pool, cfg := settlePool(t, &fakeCertProvider{}, false)
	pool.SetKeyBProvider(stepped)

	refresh := func() chan error {
		done := make(chan error, 1)
		go func() { done <- pool.Refresh(context.Background()) }()
		return done
	}
	a := refresh()
	replyA1 := <-stepped.reads
	b := refresh()
	replyB1 := <-stepped.reads
	replyB1 <- stepReply{err: errors.New("store unavailable")}
	if err := <-b; err == nil {
		t.Fatal("a rebuild whose Key B read failed reported success")
	}
	d := refresh()
	replyD1 := <-stepped.reads // read at the generation before the Notify

	pool.Invalidate() // the change A's second pass must cover
	announced := pool.invalidated.Load()

	replyA1 <- stepReply{pems: [][]byte{oldPEM}}
	replyA2 := <-stepped.reads // A lost to the failed rebuild: second pass
	replyD1 <- stepReply{pems: [][]byte{oldPEM}}
	if err := <-d; err != nil {
		t.Fatalf("the rebuild that read before the Notify: %v", err)
	}
	replyA2 <- stepReply{pems: [][]byte{oldPEM, newPEM}}

	select {
	case err := <-a:
		t.Fatalf("Refresh returned (%v) on a snapshot read before the change it settles", err)
	case replyA3 := <-stepped.reads:
		replyA3 <- stepReply{pems: [][]byte{oldPEM, newPEM}}
	}
	if err := <-a; err != nil {
		t.Fatalf("the Refresh that built again: %v", err)
	}
	if got := pool.settled.Load(); got < announced {
		t.Fatalf("settled = %d after Refresh, want at least the announced %d", got, announced)
	}
	assertTrustedByConnection(t, getConfigForClient(t, cfg), newCert)
}

// TestPool_Admit_AWithdrawalRacingTheEditLeavesAtTheNextRebuild is a tenant
// delete (or CA rotation) committing while an issuance's held CA is being
// admitted: the edit lands after the rebuild that withdrew the CA. The
// edit announces a change, so the pool is not current until a rebuild has
// re-read storage, and that rebuild drops the CA again.
func TestPool_Admit_AWithdrawalRacingTheEditLeavesAtTheNextRebuild(t *testing.T) {
	keptPEM, _ := genCAPEM(t)
	pool, cfg := settlePool(t, &fakeCertProvider{pems: [][]byte{keptPEM}}, true)
	_, withdrawn := genCAPEM(t)

	if !pool.Admit(withdrawn) {
		t.Fatal("Admit refused a CA over a snapshot that grants widening")
	}
	assertTrustedByConnection(t, getConfigForClient(t, cfg), withdrawn)
	if pool.settled.Load() >= pool.invalidated.Load() {
		t.Fatal("the pool reports itself current after a snapshot edit; no rebuild would correct it")
	}
	if err := pool.Settle(context.Background()); err != nil {
		t.Fatalf("Settle: %v", err)
	}
	assertNotTrustedByConnection(t, getConfigForClient(t, cfg), withdrawn)
	if pool.isRegisteredKeyBCA(withdrawn) {
		t.Error("a withdrawn CA still counts as a Key B tenant CA after the rebuild")
	}
}

// TestPool_AdmitAnchors_ARemoveRacingTheEditLeavesAtTheNextRebuild is the
// anchor form: an Add's anchors are admitted after a concurrent Remove's
// rebuild published without them. The next rebuild withdraws them again.
func TestPool_AdmitAnchors_ARemoveRacingTheEditLeavesAtTheNextRebuild(t *testing.T) {
	keptPEM, _ := genCAPEM(t)
	pool, cfg := settlePool(t, &fakeCertProvider{pems: [][]byte{keptPEM}}, true)
	_, removed := genCAPEM(t)

	if !pool.AdmitAnchors([]*x509.Certificate{removed}) {
		t.Fatal("AdmitAnchors refused an anchor over a snapshot that grants widening")
	}
	assertTrustedByConnection(t, getConfigForClient(t, cfg), removed)
	if err := pool.Settle(context.Background()); err != nil {
		t.Fatalf("Settle: %v", err)
	}
	assertNotTrustedByConnection(t, getConfigForClient(t, cfg), removed)
}

// TestPool_AdmitAnchors_ANonCAAnchorDoesNotRefuseTheBatch: a certificate
// that is not a CA signs no client certificate, so it is left out and the
// CAs committed beside it are still admitted.
func TestPool_AdmitAnchors_ANonCAAnchorDoesNotRefuseTheBatch(t *testing.T) {
	firstPEM, _ := genCAPEM(t)
	pool, cfg := settlePool(t, &fakeCertProvider{pems: [][]byte{firstPEM}}, true)
	_, anchor := genCAPEM(t)
	_, other := genCAPEM(t)
	notCA := *other
	notCA.IsCA = false

	if !pool.AdmitAnchors([]*x509.Certificate{&notCA, anchor}) {
		t.Fatal("one non-CA certificate refused the whole batch")
	}
	assertTrustedByConnection(t, getConfigForClient(t, cfg), anchor)
	if containsCert(pool.snapshot.Load().extra, &notCA) {
		t.Error("a non-CA certificate joined the widened pool")
	}
	if pool.AdmitAnchors([]*x509.Certificate{&notCA}) {
		t.Error("AdmitAnchors reported a batch with no CA admitted")
	}
}

type stepReply struct {
	pems [][]byte
	err  error
}

// erringSteppedCertProvider hands each Key B read to the test, which
// answers it with certificates or an error.
type erringSteppedCertProvider struct {
	fakeCertProvider
	reads chan chan stepReply
}

func (s *erringSteppedCertProvider) CACertPEMs(ctx context.Context) ([][]byte, error) {
	reply := make(chan stepReply)
	select {
	case s.reads <- reply:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case r := <-reply:
		return r.pems, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
