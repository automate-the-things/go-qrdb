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

package server

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// fakeSealedProbe is a deterministic SealedWindowProbe for tests.
type fakeSealedProbe struct {
	sealed atomic.Bool
}

func (p *fakeSealedProbe) IsSealed() bool { return p.sealed.Load() }

// listenerTestConfig returns a config with every protocol server
// disabled so ServeSealedWindow needs no ports or TLS material.
func listenerTestConfig() *config.Config {
	cfg := config.DefaultConfig()
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	cfg.Protocols.MySQL = false
	cfg.Protocols.PostgreSQL = false
	return cfg
}

// TestServeSealedWindow_NilProbe verifies the typed error when no probe
// is supplied — without one the listener could never observe unseal.
func TestServeSealedWindow_NilProbe(t *testing.T) {
	err := ServeSealedWindow(context.Background(), listenerTestConfig(), nil)
	if _, ok := err.(*NilSealedWindowProbeError); !ok {
		t.Fatalf("want *NilSealedWindowProbeError, got %T: %v", err, err)
	}
}

// TestServeSealedWindow_UnsealedReturnsImmediately verifies the loop
// exits with nil as soon as the probe reports unsealed.
func TestServeSealedWindow_UnsealedReturnsImmediately(t *testing.T) {
	probe := &fakeSealedProbe{} // zero value: unsealed
	if err := ServeSealedWindow(context.Background(), listenerTestConfig(), probe); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestServeSealedWindow_CanceledContext verifies that context
// cancellation while sealed returns *SealedWindowCanceledError.
func TestServeSealedWindow_CanceledContext(t *testing.T) {
	probe := &fakeSealedProbe{}
	probe.sealed.Store(true)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := ServeSealedWindow(ctx, listenerTestConfig(), probe)
	canceled, ok := err.(*SealedWindowCanceledError)
	if !ok {
		t.Fatalf("want *SealedWindowCanceledError, got %T: %v", err, err)
	}
	if canceled.Unwrap() == nil {
		t.Error("canceled error must wrap the context error")
	}
}

// TestServeSealedWindow_ObservesUnsealTransition verifies the poll loop
// notices a seal→unseal transition and returns nil.
func TestServeSealedWindow_ObservesUnsealTransition(t *testing.T) {
	probe := &fakeSealedProbe{}
	probe.sealed.Store(true)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- ServeSealedWindow(ctx, listenerTestConfig(), probe)
	}()

	probe.sealed.Store(false)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected error after unseal: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("ServeSealedWindow did not observe the unseal transition")
	}
}

// soWriteCeremony is a ceremony core double whose HoldsSealedWindow can be
// parked, as the real core's is while Initialize holds its lock across the
// system SO record write, and then answers what the write left behind.
type soWriteCeremony struct {
	held   atomic.Bool
	park   atomic.Pointer[pollHold]
	polled chan struct{}
}

func (c *soWriteCeremony) EnrollmentOpen(context.Context) bool { return c.held.Load() }

func (c *soWriteCeremony) HoldsSealedWindow(context.Context) bool {
	if h := c.park.Swap(nil); h != nil {
		close(h.parked)
		<-h.release
	}
	select {
	case c.polled <- struct{}{}:
	default:
	}
	return c.held.Load()
}

// TestServeSealedWindow_HoldsTheWindowAcrossAFailedSOWrite pins go-qrdb#1579
// Codex round 1 P1 (3): a poll that reads the barrier unsealed while the
// ceremony's SO record write is in flight waits for that write; when it
// fails the window stays up and admits the retried CeremonyInitialize, and
// it closes only once the SO handoff is durable.
func TestServeSealedWindow_HoldsTheWindowAcrossAFailedSOWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	probe := &fakeSealedProbe{}
	probe.sealed.Store(true)
	core := &soWriteCeremony{polled: make(chan struct{})}
	core.held.Store(true)

	done := make(chan error, 1)
	go func() {
		done <- ServeSealedWindow(ctx, listenerTestConfig(), probe, withSealedWindowCeremony(core))
	}()
	nextPoll := func(stage string) {
		t.Helper()
		select {
		case <-core.polled:
		case err := <-done:
			t.Fatalf("%s: the sealed window closed (%v)", stage, err)
		case <-ctx.Done():
			t.Fatalf("%s: the poll loop never polled", stage)
		}
	}

	// Initialize unsealed the barrier and is writing the SO record: the
	// next poll reads the barrier unsealed and waits on the ceremony.
	hold := &pollHold{parked: make(chan struct{}), release: make(chan struct{})}
	core.park.Store(hold)
	probe.sealed.Store(false)
	select {
	case <-hold.parked:
	case <-ctx.Done():
		t.Fatal("the poll never consulted the ceremony with the barrier unsealed")
	}
	// The write fails: the M-of-N handoff stays pending.
	close(hold.release)
	nextPoll("after the failed SO write")
	nextPoll("a later poll")

	listener := NewSealedWindowListenerProbe(probe, nil).(sealedWindowListenerProbe)
	listener.ceremony = core
	decision := sealedwindow.Decide(sealedwindow.Request{
		Sealed: listener.IsSealed(), Listener: true, Allowlisted: true,
		PreOperationalOnly: true, EnrollmentOpen: listener.EnrollmentOpen(ctx),
	})
	if decision != sealedwindow.Serve {
		t.Fatalf("the held window refuses the retried CeremonyInitialize: %v", decision)
	}

	// The retry records the SO: the window closes.
	core.held.Store(false)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeSealedWindow after the SO handoff: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("the window never closed after the SO handoff")
	}
}

// TestSealedWindowErrorStrings exercises the error formatting for both
// wrapped and bare variants.
func TestSealedWindowErrorStrings(t *testing.T) {
	if (&SealedWindowStartError{}).Error() == "" {
		t.Error("SealedWindowStartError must have a message")
	}
	if (&SealedWindowStartError{Err: context.Canceled}).Unwrap() != context.Canceled {
		t.Error("SealedWindowStartError must unwrap its cause")
	}
	if (&SealedWindowCanceledError{}).Error() == "" {
		t.Error("SealedWindowCanceledError must have a message")
	}
	if (&NilSealedWindowProbeError{}).Error() == "" {
		t.Error("NilSealedWindowProbeError must have a message")
	}
}

// enrollmentFixture is a boot-time sealed-window listener over a real
// barrier and ceremony core, answering on REST.
type enrollmentFixture struct {
	barrier *seal.StorageBarrier
	core    *ceremony.CeremonyService
	client  *http.Client
	base    string
}

// startEnrollmentListener boots the sealed-window listener over a barrier
// that prepare puts in the state under test, with a fresh ceremony core -- the
// state a restarted daemon is in, since ceremony state is in memory.
func startEnrollmentListener(t *testing.T, prepare func(ctx context.Context, b *seal.StorageBarrier)) *enrollmentFixture {
	t.Helper()
	return startEnrollmentListenerOn(t, seal.NewMemoryBackend(), prepare)
}

// startEnrollmentListenerOn is startEnrollmentListener over base.
func startEnrollmentListenerOn(t *testing.T, base seal.StorageBackend, prepare func(ctx context.Context, b *seal.StorageBarrier)) *enrollmentFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sw, err := seal.NewSoftwareStrategy(context.Background(), []byte("test-master-key-32bytes!abcdefgh"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(logger, base,
		seal.BarrierConfig{RootKeyPath: "root-key", PreferenceOrder: []seal.StrategyID{seal.StrategyPassphrase}}, sw)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = barrier.Close() })
	prepare(ctx, barrier)
	if !barrier.IsSealed() {
		t.Fatal("prepare must leave the barrier sealed")
	}

	core, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{DataDir: t.TempDir()}, barrier, logger)
	if err != nil {
		t.Fatalf("NewCeremonyService: %v", err)
	}
	core.SetCA(testServerCA)
	core.SetTrustDomain(authtest.ClientTrustDomain)

	cfg := testConfig(t, true, false)
	tlsCfg := selfSignedTLSConfig(t)
	serveCtx, stopServe := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- ServeSealedWindow(serveCtx, cfg, barrier, WithTLS(tlsCfg),
			WithCeremonyService(service.NewCeremonyService(core)),
			WithBarrierService(service.NewBarrierServiceWithCeremony(barrier, core)))
	}()
	t.Cleanup(func() {
		stopServe()
		<-done
	})

	f := &enrollmentFixture{
		barrier: barrier,
		core:    core,
		client:  &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg.Clone()}},
		base:    "https://127.0.0.1:" + strconv.Itoa(cfg.Server.AdminPort),
	}
	t.Cleanup(f.client.CloseIdleConnections)

	retry := time.NewTicker(20 * time.Millisecond)
	defer retry.Stop()
	for {
		// A sealed node answers nothing but unseal and, before it is
		// initialized, barrier status, so "up and sealed" is the typed sealed
		// refusal on a route off the allowlist in every barrier state.
		code, body, err := f.do(ctx, http.MethodGet, "/health", nil)
		if err == nil && code == http.StatusServiceUnavailable && strings.Contains(body, `"code":"SEALED"`) {
			return f
		}
		select {
		case <-ctx.Done():
			t.Fatalf("sealed-window listener never answered: code %d, err %v", code, err)
		case <-retry.C:
		}
	}
}

func (f *enrollmentFixture) do(ctx context.Context, method, path string, body []byte) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, method, f.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := f.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out), nil
}

// registerAnonymously submits an unseal-officer registration with no
// credentials.
func (f *enrollmentFixture) registerAnonymously(t *testing.T, username string) (int, string) {
	t.Helper()
	return f.registerAnonymouslyAt(t, "/v1/barrier/officers", username)
}

// registerAnonymouslyAt submits an officer registration to path with no
// credentials.
func (f *enrollmentFixture) registerAnonymouslyAt(t *testing.T, path, username string) (int, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	der, err := x509.CreateCertificateRequest(crand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: username}}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}
	body, err := json.Marshal(map[string]string{
		"username": username,
		"csr_pem":  string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})),
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	code, out, err := f.do(ctx, http.MethodPost, path, body)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	return code, out
}

// TestSealedWindow_OfficerEnrollmentClosedAfterInitialization pins the
// PreOperationalOnly exemption. Officer registration CA-signs any CSR it is
// given and assigns a share index, and on the boot-time sealed-window listener
// it is anonymous. That is justified only while the enrollment ceremony is
// still open. A daemon restarted while sealed after its barrier was
// initialized starts with a fresh, pre-operational ceremony in memory, and the
// listener used to go on enrolling anyone who asked -- handing an anonymous
// caller a certificate signed by the cluster CA.
func TestSealedWindow_OfficerEnrollmentClosedAfterInitialization(t *testing.T) {
	f := startEnrollmentListener(t, func(ctx context.Context, b *seal.StorageBarrier) {
		// The system barrier is brought up directly here, on the raw
		// barrier, before startEnrollmentListener wraps it in a
		// ceremony-backed BarrierService -- the shape go-qrdb#548 refuses
		// BarrierInitialize for. This test is about the enrollment
		// listener's PreOperationalOnly gate, not about how the barrier
		// came up.
		if err := b.Initialize(ctx, seal.MustCredentials(context.Background(), []byte("sealed-window-enrollment-pass"))); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		if err := b.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
	})

	code, out := f.registerAnonymously(t, "mallory")
	if strings.Contains(out, "BEGIN CERTIFICATE") {
		t.Fatalf("an anonymous caller enrolled an officer after initialization and was issued a CA-signed certificate (status %d)", code)
	}
	if code != http.StatusServiceUnavailable || !strings.Contains(out, `"code":"SEALED"`) {
		t.Fatalf("anonymous officer registration after initialization: status %d, body %s; want 503 SEALED", code, out)
	}
}

// TestSealedWindow_OfficerEnrollmentClosedByOperationalMarker: a ceremony
// that reached operational persists a marker the sealed window reads, so the
// exemption stays closed across a restart whatever the barrier's state.
func TestSealedWindow_OfficerEnrollmentClosedByOperationalMarker(t *testing.T) {
	f := startEnrollmentListener(t, func(ctx context.Context, b *seal.StorageBarrier) {
		if err := b.MarkCeremonyOperational(ctx); err != nil {
			t.Fatalf("MarkCeremonyOperational: %v", err)
		}
	})

	code, out := f.registerAnonymously(t, "mallory")
	if code != http.StatusServiceUnavailable || !strings.Contains(out, `"code":"SEALED"`) {
		t.Fatalf("anonymous officer registration with the operational marker set: status %d, body %s; want 503 SEALED", code, out)
	}
}

// TestSealedWindow_OfficerEnrollmentOpenBeforeInitialization: first boot
// still works -- officers register anonymously on the sealed-window listener
// before the barrier is initialized, into the unseal domain and the recovery
// domain alike. seal:officer_register is ScopeCross, so on an authenticated
// listener only a system-tenant identity may register; this listener has no
// authentication middleware and runs no scope rule, so the pre-operational
// exemption (sealedwindow.PreOperationalOnly) is what admits the anonymous
// first-boot officer, and the scope change must not reach it.
func TestSealedWindow_OfficerEnrollmentOpenBeforeInitialization(t *testing.T) {
	for _, path := range []string{"/v1/barrier/officers", "/v1/barrier/recovery/officers"} {
		t.Run(path, func(t *testing.T) {
			f := startEnrollmentListener(t, func(context.Context, *seal.StorageBarrier) {})

			code, out := f.registerAnonymouslyAt(t, path, "alice")
			if code != http.StatusOK || !strings.Contains(out, "BEGIN CERTIFICATE") {
				t.Fatalf("first-boot officer registration: status %d, body %s; want 200 with a certificate", code, out)
			}
		})
	}
}

// stallingMarkerBackend blocks every read of the ceremony-operational marker
// until the reader's context ends: a seal store that has stopped answering.
type stallingMarkerBackend struct {
	seal.StorageBackend
}

func (b *stallingMarkerBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, ".ceremony-operational") {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return b.StorageBackend.Get(ctx, key)
}

// TestSealedWindow_EnrollmentProbeIsBounded: the listener asks the barrier
// whether enrollment is open on every registration. That read must be bounded
// -- by the request and a short deadline -- and fail closed when it runs out.
// It used to run under context.Background(), so a seal store that stopped
// answering held the request, and the listener's admission, forever.
func TestSealedWindow_EnrollmentProbeIsBounded(t *testing.T) {
	f := startEnrollmentListenerOn(t, &stallingMarkerBackend{StorageBackend: seal.NewMemoryBackend()},
		func(context.Context, *seal.StorageBarrier) {})

	type result struct {
		code int
		out  string
	}
	done := make(chan result, 1)
	go func() {
		code, out := f.registerAnonymously(t, "alice")
		done <- result{code, out}
	}()
	select {
	case r := <-done:
		if r.code != http.StatusServiceUnavailable || !strings.Contains(r.out, `"code":"SEALED"`) {
			t.Fatalf("registration with an unreadable marker: status %d, body %s; want 503 SEALED (fail closed)", r.code, r.out)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("the enrollment probe never returned: it is not bounded")
	}
}

// initializedReadProbe is a sealed barrier that counts its Initialized reads.
type initializedReadProbe struct {
	reads int
	err   error
}

func (*initializedReadProbe) IsSealed() bool { return true }

func (p *initializedReadProbe) Initialized(ctx context.Context) (bool, error) {
	p.reads++
	if _, ok := ctx.Deadline(); !ok {
		return false, errors.New("unbounded read")
	}
	return true, p.err
}

// TestNewSealedWindowListenerProbe_ReadsInitializedOnce: building the probe
// reads the barrier's Initialized once, under a deadline, so the sealed
// window's status answers from memory; a failed read does not stop the build.
func TestNewSealedWindowListenerProbe_ReadsInitializedOnce(t *testing.T) {
	for _, readErr := range []error{nil, errors.New("store unavailable")} {
		barrier := &initializedReadProbe{err: readErr}
		if p := NewSealedWindowListenerProbe(barrier, nil); p == nil || !p.IsSealed() {
			t.Fatalf("read error %v: probe = %v, want one that reports sealed", readErr, p)
		}
		if barrier.reads != 1 {
			t.Errorf("read error %v: Initialized read %d times at build, want 1", readErr, barrier.reads)
		}
	}
}

// TestNewSealedWindowListenerProbe_PrimesTheBarrier: on a real barrier the
// read at build leaves its initialized state known, so barrier status on the
// sealed window needs no store read.
func TestNewSealedWindowListenerProbe_PrimesTheBarrier(t *testing.T) {
	ctx := context.Background()
	sw, err := seal.NewSoftwareStrategy(ctx, []byte("test-master-key-32bytes!abcdefgh"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "root-key", PreferenceOrder: []seal.StrategyID{seal.StrategyPassphrase}}, sw)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = barrier.Close() })
	if _, known := barrier.InitializedCached(); known {
		t.Fatal("a new barrier already knows whether it is initialized")
	}
	NewSealedWindowListenerProbe(barrier, nil)
	if initialized, known := barrier.InitializedCached(); !known || initialized {
		t.Errorf("InitializedCached after the probe = (%v, %v), want (false, true)", initialized, known)
	}
}

type fixedSealedProbe struct{ sealed bool }

func (p fixedSealedProbe) IsSealed() bool { return p.sealed }

// A probe built over a barrier reports its sealed state, and with no ceremony
// core there is no enrollment to keep open.
func TestNewSealedWindowListenerProbe_FollowsTheBarrier(t *testing.T) {
	for _, sealed := range []bool{true, false} {
		p := NewSealedWindowListenerProbe(fixedSealedProbe{sealed: sealed}, nil)
		if p.IsSealed() != sealed {
			t.Errorf("IsSealed() = %v, want %v", p.IsSealed(), sealed)
		}
		if p.EnrollmentOpen(context.Background()) {
			t.Error("enrollment reported open with no ceremony core")
		}
		p.Admit(true)()
		p.Admit(false)()
	}
}

// Without a barrier probe there is nothing to observe, so the probe fails
// closed: unsealed, enrollment closed, and every listener gate refuses.
func TestNewSealedWindowListenerProbe_NilBarrierFailsClosed(t *testing.T) {
	p := NewSealedWindowListenerProbe(nil, nil)
	if p == nil {
		t.Fatal("nil probe returned")
	}
	if p.IsSealed() || p.EnrollmentOpen(context.Background()) {
		t.Fatal("a probe with no barrier admitted a request")
	}
}

// pollSignalProbe reports the real barrier's sealed state. A hold armed on it
// parks the next IsSealed call, before it reads that state, until the hold is
// released. With no request in flight the only caller is ServeSealedWindow's
// poll loop, so a hold armed between requests parks the loop: the listener
// cannot be torn down while it is held.
type pollSignalProbe struct {
	barrier *seal.StorageBarrier
	hold    atomic.Pointer[pollHold]
}

// pollHold is one armed hold: parked closes when a call takes it, and the
// call returns once release closes.
type pollHold struct {
	parked  chan struct{}
	release chan struct{}
}

func (p *pollSignalProbe) IsSealed() bool {
	if h := p.hold.Swap(nil); h != nil {
		close(h.parked)
		<-h.release
	}
	return p.barrier.IsSealed()
}

// TestServeSealedWindow_RefusesAnonymousRequestsAfterUnseal pins the
// unseal race on the boot-time sealed-window listener. That listener has no
// authentication middleware -- while sealed there is no identity plane to
// authenticate against -- so the only thing between an anonymous caller and
// every route registered on it is the sealed-window gate. The gate used to
// become a pass-through the moment the barrier unsealed, and the listener kept
// serving until the next poll noticed and Stop completed. In that window an
// anonymous DELETE /v1/barrier/recovery ran against an unsealed barrier and
// destroyed the recovery-key metadata.
//
// The listener must refuse every request once the barrier is unsealed, on the
// request itself rather than on the next poll. The test parks the poll loop
// so that request lands in the window deterministically, then releases it and
// checks the teardown: the unseal response closes its connection (RFC 9112
// §9.6), so a request after teardown fails at connect, never on a reused
// connection the teardown closed under it (main red 61439), and still never
// reaches the barrier.
func TestServeSealedWindow_RefusesAnonymousRequestsAfterUnseal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	secret := []byte("sealed-window-race-passphrase-32b")
	sw, err := seal.NewSoftwareStrategy(context.Background(), []byte("test-master-key-32bytes!abcdefgh"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "root-key", PreferenceOrder: []seal.StrategyID{seal.StrategyPassphrase}}, sw)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = barrier.Close() })
	// This test needs recovery metadata to exist, so the recovery domain gets
	// three holders from the faithful in-memory distributor.
	distributor := sealtest.NewDistributor()
	distributor.SetHolders(seal.DomainRecovery, "r1", "r2", "r3")
	barrier.SetCeremonyDistributor(distributor)
	barrierSvc := service.NewBarrierService(barrier)
	// barrierSvc is built without a ceremony (NewBarrierService, not
	// NewBarrierServiceWithCeremony), so BarrierInitialize delegates
	// straight to the barrier rather than being refused (go-qrdb#548
	// refuses it only for a ceremony-backed BarrierService, qrdbd's own
	// system barrier shape); this test's barrierSvc has no such shape.
	if err := barrierSvc.BarrierInitialize(ctx, secret); err != nil {
		t.Fatalf("BarrierInitialize: %v", err)
	}
	if _, err := barrierSvc.BarrierGenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("BarrierGenerateRecoveryKeys: %v", err)
	}
	if err := barrierSvc.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}

	cfg := testConfig(t, true, false)
	tlsCfg := selfSignedTLSConfig(t)
	probe := &pollSignalProbe{barrier: barrier}

	serveCtx, stopServe := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- ServeSealedWindow(serveCtx, cfg, probe, WithTLS(tlsCfg), WithBarrierService(barrierSvc))
	}()
	served := sync.OnceValue(func() error { return <-done })
	t.Cleanup(func() {
		stopServe()
		_ = served()
	})

	client := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg.Clone()}}
	t.Cleanup(client.CloseIdleConnections)
	base := "https://127.0.0.1:" + strconv.Itoa(cfg.Server.AdminPort)
	// do reports the status code and whether the response closed its
	// connection.
	do := func(method, path string, body []byte) (int, bool, error) {
		req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(body))
		if err != nil {
			return 0, false, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return 0, false, err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, resp.Close, nil
	}
	recoveryKeysSurvive := func(stage string, code int, err error) {
		t.Helper()
		has, hasErr := barrierSvc.BarrierHasRecoveryKeys(ctx)
		if hasErr != nil {
			t.Fatalf("BarrierHasRecoveryKeys: %v", hasErr)
		}
		if !has {
			t.Fatalf("an anonymous DELETE /v1/barrier/recovery %s reached the unsealed barrier through the sealed-window listener (code %d, err %v): recovery keys destroyed", stage, code, err)
		}
	}

	// Wait for the listener: a sealed node answers barrier status with its
	// initialized flag, so it is up once a status request is served.
	retry := time.NewTicker(20 * time.Millisecond)
	defer retry.Stop()
	for {
		code, _, err := do(http.MethodGet, "/v1/barrier/status", nil)
		if err == nil && code == http.StatusOK {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("sealed-window listener never answered: last code %d, err %v", code, err)
		case <-retry.C:
		}
	}

	// Park the poll loop: no request is in flight, so its next poll takes
	// the hold before it reads the sealed state.
	hold := &pollHold{parked: make(chan struct{}), release: make(chan struct{})}
	releaseHold := sync.OnceFunc(func() { close(hold.release) })
	t.Cleanup(releaseHold)
	probe.hold.Store(hold)
	select {
	case <-hold.parked:
	case <-ctx.Done():
		t.Fatal("the sealed-window poll loop never polled")
	}

	unseal, err := json.Marshal(map[string][]byte{"secret": secret})
	if err != nil {
		t.Fatalf("marshal unseal request: %v", err)
	}
	code, closed, err := do(http.MethodPost, "/v1/barrier/unseal", unseal)
	if err != nil || code/100 != 2 {
		t.Fatalf("anonymous unseal on the sealed-window listener: code %d, err %v", code, err)
	}
	if barrier.IsSealed() {
		t.Fatal("the unseal request did not unseal the barrier")
	}
	if !closed {
		t.Fatal("the unseal response kept its connection open; teardown can close it under the client's next request")
	}

	// In the window: the barrier is unsealed and the listener is still up.
	code, closed, err = do(http.MethodDelete, "/v1/barrier/recovery", nil)
	recoveryKeysSurvive("in the window", code, err)
	if err != nil {
		t.Fatalf("DELETE /v1/barrier/recovery: %v; want the listener to answer 503 itself", err)
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("DELETE /v1/barrier/recovery after unseal: code %d, want %d", code, http.StatusServiceUnavailable)
	}
	if !closed {
		t.Fatal("the refusal after unseal kept its connection open; teardown can close it under the client's next request")
	}

	// Release the poll loop: it sees the unseal and tears the listener down.
	releaseHold()
	if err := served(); err != nil {
		t.Fatalf("ServeSealedWindow after unseal: %v", err)
	}
	code, _, err = do(http.MethodDelete, "/v1/barrier/recovery", nil)
	recoveryKeysSurvive("after teardown", code, err)
	if err == nil {
		t.Fatalf("DELETE /v1/barrier/recovery after teardown: code %d, want no listener to answer", code)
	}
}

// TestServeSealedWindow_StartsNoSQLListener: the SQL wire protocols carry no
// sealed-window verb, so the boot-time listener has nothing to serve on them
// and must not open them, while a regular server with the same config does.
func TestServeSealedWindow_StartsNoSQLListener(t *testing.T) {
	var started []string
	prevMySQL, prevPg := startMySQLFn, startPgSQLFn
	t.Cleanup(func() { startMySQLFn, startPgSQLFn = prevMySQL, prevPg })
	startMySQLFn = func(*Server) error { started = append(started, "mysql"); return nil }
	startPgSQLFn = func(*Server) error { started = append(started, "pgsql"); return nil }

	cfg := listenerTestConfig()
	cfg.Protocols.MySQL = true
	cfg.Protocols.PostgreSQL = true
	probe := &fakeSealedProbe{}

	listener := New(cfg, nil, nil, withSealedWindowListener(probe))
	if err := listener.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	listener.Stop()
	if len(started) != 0 {
		t.Fatalf("the sealed-window listener started %v", started)
	}

	regular := New(cfg, nil, nil, WithSealedWindowProbe(probe))
	if err := regular.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	regular.Stop()
	if len(started) != 2 {
		t.Fatalf("a regular server started %v, want mysql and pgsql", started)
	}
}

// TestSealedWindowOptions_LastWins: WithSealedWindowProbe and
// withSealedWindowListener select one gate; the last applied wins.
func TestSealedWindowOptions_LastWins(t *testing.T) {
	probe := &fakeSealedProbe{}
	var o serverOptions
	withSealedWindowListener(probe)(&o)
	if o.sealedWindowProbe == nil || !o.sealedWindowListener {
		t.Fatal("withSealedWindowListener did not select the listener gate")
	}
	WithSealedWindowProbe(probe)(&o)
	if o.sealedWindowListener {
		t.Fatal("WithSealedWindowProbe applied last must select the regular gate")
	}
}

// TestResolveSealedWindowProbe: the resolver returns the probe the last
// WithSealedWindowProbe installs, nil when none does, and never the
// sealed-window listener's internal probe.
func TestResolveSealedWindowProbe(t *testing.T) {
	first, last := fixedSealedProbe{sealed: true}, fixedSealedProbe{sealed: false}
	if got := ResolveSealedWindowProbe(); got != nil {
		t.Fatalf("no options: probe = %v, want nil", got)
	}
	if got := ResolveSealedWindowProbe(WithVersion("v"), nil); got != nil {
		t.Fatalf("no probe option: probe = %v, want nil", got)
	}
	if got := ResolveSealedWindowProbe(WithSealedWindowProbe(first), WithSealedWindowProbe(last)); got != last {
		t.Fatalf("probe = %v, want the last one installed", got)
	}
	if got := ResolveSealedWindowProbe(withSealedWindowListener(first)); got != nil {
		t.Fatalf("listener probe resolved as an embedder probe: %v", got)
	}
}
