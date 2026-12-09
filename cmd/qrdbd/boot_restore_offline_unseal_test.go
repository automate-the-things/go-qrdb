package main

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// offlineUnsealPassphrase is the passphrase the sealed data directories of
// these tests are initialized with.
const offlineUnsealPassphrase = "boot-restore-offline-unseal"

// sealedSystemConfig is a passphrase-sealed system barrier, the barrier the
// unseal ceremony drives (bootThroughUnsealCeremony).
func sealedSystemConfig() qrdbconfig.SealConfig {
	return qrdbconfig.SealConfig{Enabled: true, Strategy: "", RootKeyPath: "__sys:seal/root_key"}
}

// sealedDataDir returns a data directory whose system barrier is initialized
// with offlineUnsealPassphrase and closed sealed, as a node that was shut
// down finds it on its next boot.
func sealedDataDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	f := &startFlags{dataDir: dir, deploymentID: 1, sealConfig: sealedSystemConfig()}
	sub, err := initSealSubsystem(f, context.Background(), nil)
	if err != nil {
		t.Fatalf("initSealSubsystem: %v", err)
	}
	if err := service.NewBarrierService(sub.SealBarrier).BarrierInitialize(context.Background(), []byte(offlineUnsealPassphrase)); err != nil {
		_ = sub.Close()
		t.Fatalf("BarrierInitialize: %v", err)
	}
	if err := sub.Close(); err != nil {
		t.Fatalf("close the seal subsystem: %v", err)
	}
	return dir
}

// writeUnsealCredentials writes secret to a credentials file, as an operator
// does with echo.
func writeUnsealCredentials(t *testing.T, secret string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "unseal")
	if err := os.WriteFile(path, []byte(secret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// tcpBound reports whether host:port accepts a TCP connection.
func tcpBound(host string, port int) bool {
	if port == 0 {
		return false
	}
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), 500*time.Millisecond)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// noSealedWindow fails t if the sealed-window unseal listener ever starts
// opening during t.
func noSealedWindow(t *testing.T) *atomic.Bool {
	t.Helper()
	var opened atomic.Bool
	prev := sealedWindowOpening
	t.Cleanup(func() { sealedWindowOpening = prev })
	sealedWindowOpening = func() { opened.Store(true) }
	return &opened
}

// A sealed node's boot restore unseals offline from --unseal-credentials-file
// (a file, or - for stdin), with the same passphrase the unseal API takes.
// Nothing binds until the restore ends: not the unseal listener, not the
// admin or gRPC listeners, and not the trust-anchor advertisement, which
// starts after the restore and before the node serves.
func TestBootRestore_SealedNodeUnsealsOfflineBeforeAnyListener(t *testing.T) {
	for _, tc := range []struct {
		name  string
		creds func(t *testing.T) string
	}{
		{"file", func(t *testing.T) string { return writeUnsealCredentials(t, offlineUnsealPassphrase) }},
		{"stdin", func(t *testing.T) string {
			prev := unsealStdin
			t.Cleanup(func() { unsealStdin = prev })
			unsealStdin = strings.NewReader(offlineUnsealPassphrase + "\n")
			return unsealCredentialsStdin
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backupDir, keyDir, _ := seedBootRestoreBackup(t)
			dataDir := sealedDataDir(t)
			credentials := tc.creds(t)
			window := noSealedWindow(t)

			var mu sync.Mutex
			var events []string
			record := func(e string) {
				mu.Lock()
				defer mu.Unlock()
				events = append(events, e)
			}
			var f *startFlags
			bound := func(when string) {
				host := resolveNoiseHost(f)
				for name, port := range map[string]int{"admin": f.adminPort, "grpc": f.grpcPort, "noise": f.bootstrapNoisePort} {
					if tcpBound(host, port) {
						t.Errorf("%s: the %s port %d is bound before the restore ended", when, name, port)
					}
				}
			}

			prevFault, prevDone, prevUnsealed, prevAnchor := bootRestoreFault, bootRestoreDone, barrierUnsealed, anchorAdvertised
			t.Cleanup(func() {
				bootRestoreFault, bootRestoreDone, barrierUnsealed, anchorAdvertised = prevFault, prevDone, prevUnsealed, prevAnchor
			})
			bootRestoreFault = func() error { record("trail-open"); return nil }
			barrierUnsealed = func() { bound("unsealed"); record("unsealed") }
			bootRestoreDone = func() { bound("restore-complete"); record("restore-complete") }
			anchorAdvertised = func() { record("anchor") }
			serving := servingHook(t)
			inner := serverServing
			serverServing = func() {
				record("serving")
				inner()
			}

			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				f = standaloneStartFlags(dataDir, p, "")
				f.sealConfig = sealedSystemConfig()
				f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
				f.unsealCredentialsFile = credentials
				return runStartLaunch(t, f, hookFired(serving))
			})
			anchorServed := tcpBound(resolveNoiseHost(f), f.bootstrapNoisePort)
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("sealed boot restore = %v, want a node that serves and stops cleanly", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)

			if window.Load() {
				t.Fatal("the sealed-window unseal listener opened during a boot restore")
			}
			if noiseServed() && !anchorServed {
				t.Error("the trust anchor is not advertised once the restored node serves")
			}
			mu.Lock()
			defer mu.Unlock()
			if want := []string{"trail-open", "unsealed", "restore-complete", "anchor", "serving"}; !reflect.DeepEqual(events, want) {
				t.Fatalf("boot events = %v, want %v", events, want)
			}
		})
	}
}

// A sealed node's boot restore refuses to start without credentials, or
// with the wrong ones, and binds nothing: it never falls back to the unseal
// listener. Both modes restore after the unseal, so both refuse.
func TestBootRestore_SealedNodeRefusesWithoutGoodCredentials(t *testing.T) {
	for _, tc := range []struct {
		name        string
		standalone  bool
		credentials func(t *testing.T) string
		check       func(t *testing.T, err error)
	}{
		{"standalone-none", true, func(*testing.T) string { return "" }, wantCredentialsRequired},
		{"raft-none", false, func(*testing.T) string { return "" }, wantCredentialsRequired},
		{"standalone-wrong", true, func(t *testing.T) string { return writeUnsealCredentials(t, "not-the-passphrase") }, wantOfflineUnsealRefused},
		{"standalone-empty", true, func(t *testing.T) string { return writeUnsealCredentials(t, "") }, wantOfflineUnsealRefused},
		{"raft-wrong", false, func(t *testing.T) string { return writeUnsealCredentials(t, "not-the-passphrase") }, wantOfflineUnsealRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backupDir, keyDir, _ := seedBootRestoreBackup(t)
			dataDir := sealedDataDir(t)
			window := noSealedWindow(t)
			var unsealed atomic.Bool
			prevUnsealed := barrierUnsealed
			t.Cleanup(func() { barrierUnsealed = prevUnsealed })
			barrierUnsealed = func() { unsealed.Store(true) }

			p, err := drawDaemonPorts()
			if err != nil {
				t.Fatalf("draw ports: %v", err)
			}
			f := fullStartFlags(dataDir, p)
			if tc.standalone {
				f = standaloneStartFlags(dataDir, p, "")
			}
			f.sealConfig = sealedSystemConfig()
			f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
			f.unsealCredentialsFile = tc.credentials(t)
			tc.check(t, runStartUntilExit(t, f))

			if window.Load() {
				t.Fatal("the refused boot restore opened the sealed-window unseal listener")
			}
			if unsealed.Load() {
				t.Fatal("the refused boot restore reported the barrier unsealed")
			}
			host := resolveNoiseHost(f)
			for name, port := range map[string]int{"admin": f.adminPort, "grpc": f.grpcPort, "noise": f.bootstrapNoisePort} {
				if tcpBound(host, port) {
					t.Errorf("the %s port %d is bound after a refused boot restore", name, port)
				}
			}
		})
	}
}

// emptyNodeBootstrap is the material a boot restore onto an empty data
// directory reads: the node's TLS (the operator's CA, by file), an admin
// certificate that CA issued, and the SO and user PIN files.
type emptyNodeBootstrap struct {
	caFile, certFile, keyFile string
	adminCertFile             string
	soPINFile, userPINFile    string
}

// newEmptyNodeBootstrap writes a CA and node certificate for the daemon to
// load from --tls-*-file, and an admin certificate for the system tenant's
// admin issued from that same CA, beside the two PIN files.
func newEmptyNodeBootstrap(t *testing.T) emptyNodeBootstrap {
	t.Helper()
	dir := t.TempDir()
	bundle, err := generateCATLS()
	if err != nil {
		t.Fatalf("generate the node's CA: %v", err)
	}
	caBlock, _ := pem.Decode(bundle.CACertPEM)
	keyBlock, _ := pem.Decode(bundle.CAKeyPEM)
	if caBlock == nil || keyBlock == nil {
		t.Fatal("the generated CA material holds no PEM block")
	}
	caCert, err := x509.ParseCertificate(caBlock.Bytes)
	if err != nil {
		t.Fatalf("parse the CA certificate: %v", err)
	}
	caKey, err := x509.ParseECPrivateKey(keyBlock.Bytes)
	if err != nil {
		t.Fatalf("parse the CA key: %v", err)
	}
	adminCertPEM, _, err := clustertls.GenerateClientCert(caCert, caKey, qrdbconfig.DefaultClusterTrustDomain, tenantid.System, "admin", clustertls.ClientValidity)
	if err != nil {
		t.Fatalf("issue the admin certificate: %v", err)
	}
	b := emptyNodeBootstrap{
		caFile:        filepath.Join(dir, "ca.pem"),
		certFile:      filepath.Join(dir, "node-cert.pem"),
		keyFile:       filepath.Join(dir, "node-key.pem"),
		adminCertFile: filepath.Join(dir, "admin-cert.pem"),
		soPINFile:     filepath.Join(dir, "so.pin"),
		userPINFile:   filepath.Join(dir, "user.pin"),
	}
	for path, data := range map[string][]byte{
		b.caFile:        bundle.CACertPEM,
		b.certFile:      bundle.CertPEM,
		b.keyFile:       bundle.KeyPEM,
		b.adminCertFile: adminCertPEM,
		b.soPINFile:     []byte("boot-restore-so-pin"),
		b.userPINFile:   []byte("boot-restore-user-pin"),
	} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	return b
}

// apply points f at the material; the admin certificate only when withCert.
func (b emptyNodeBootstrap) apply(f *startFlags, withCert bool) {
	f.tlsCAFile, f.tlsCertFile, f.tlsKeyFile = b.caFile, b.certFile, b.keyFile
	if withCert {
		f.restoreAdminCertFile = b.adminCertFile
	}
	f.restoreSOPINFile, f.restoreUserPINFile = b.soPINFile, b.userPINFile
}

// TestBootRestore_EmptyDataDirBootstrapsOfflineBeforeAnyListener boots a
// restore onto an empty data directory: the barrier is initialized from
// --unseal-credentials-file and the bootstrap ceremony binds the operator's
// admin certificate, issued from the node's CA, before the restore; no port
// is bound until the restore has ended, and the restored node serves.
func TestBootRestore_EmptyDataDirBootstrapsOfflineBeforeAnyListener(t *testing.T) {
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	dataDir := t.TempDir()
	material := newEmptyNodeBootstrap(t)
	credentials := writeUnsealCredentials(t, offlineUnsealPassphrase)
	window := noSealedWindow(t)

	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	}
	var f *startFlags
	bound := func(when string) {
		host := resolveNoiseHost(f)
		for name, port := range map[string]int{"admin": f.adminPort, "grpc": f.grpcPort, "noise": f.bootstrapNoisePort} {
			if tcpBound(host, port) {
				t.Errorf("%s: the %s port %d is bound before the restore ended", when, name, port)
			}
		}
	}

	prevFault, prevDone, prevUnsealed := bootRestoreFault, bootRestoreDone, barrierUnsealed
	t.Cleanup(func() {
		bootRestoreFault, bootRestoreDone, barrierUnsealed = prevFault, prevDone, prevUnsealed
	})
	bootRestoreFault = func() error { record("trail-open"); return nil }
	barrierUnsealed = func() { bound("unsealed"); record("unsealed") }
	bootRestoreDone = func() { bound("restore-complete"); record("restore-complete") }
	serving := servingHook(t)
	inner := serverServing
	serverServing = func() {
		record("serving")
		inner()
	}

	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f = standaloneStartFlags(dataDir, p, "")
		f.sealConfig = sealedSystemConfig()
		f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
		f.unsealCredentialsFile = credentials
		material.apply(f, true)
		return runStartLaunch(t, f, hookFired(serving))
	})
	if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
		t.Fatalf("empty-node boot restore = %v, want a node that serves and stops cleanly", err)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)

	if window.Load() {
		t.Fatal("the sealed-window unseal listener opened during an empty-node boot restore")
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"trail-open", "unsealed", "restore-complete", "serving"}; !reflect.DeepEqual(events, want) {
		t.Fatalf("boot events = %v, want %v", events, want)
	}
}

// TestBootRestore_EmptyDataDirRefusesWithoutAdminCert refuses a boot
// restore onto an empty data directory that names no admin certificate,
// naming --restore-admin-cert-file, before the barrier is initialized and
// before any port is bound.
func TestBootRestore_EmptyDataDirRefusesWithoutAdminCert(t *testing.T) {
	backupDir, keyDir, _ := seedBootRestoreBackup(t)
	dataDir := t.TempDir()
	material := newEmptyNodeBootstrap(t)
	window := noSealedWindow(t)
	var unsealed atomic.Bool
	prevUnsealed := barrierUnsealed
	t.Cleanup(func() { barrierUnsealed = prevUnsealed })
	barrierUnsealed = func() { unsealed.Store(true) }

	p, err := drawDaemonPorts()
	if err != nil {
		t.Fatalf("draw ports: %v", err)
	}
	f := standaloneStartFlags(dataDir, p, "")
	f.sealConfig = sealedSystemConfig()
	f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
	f.unsealCredentialsFile = writeUnsealCredentials(t, offlineUnsealPassphrase)
	material.apply(f, false)
	err = runStartUntilExit(t, f)

	var target *BootRestoreBootstrapFlagRequiredError
	if !errors.As(err, &target) || target.BackupID != "boot" || target.Flag != "--restore-admin-cert-file" {
		t.Fatalf("runStart = %v (%T), want *BootRestoreBootstrapFlagRequiredError for --restore-admin-cert-file", err, err)
	}
	if !strings.Contains(err.Error(), "--restore-admin-cert-file is not set") {
		t.Fatalf("refusal %q does not name --restore-admin-cert-file as the missing flag", err)
	}
	if window.Load() {
		t.Fatal("the refused boot restore opened the sealed-window unseal listener")
	}
	if unsealed.Load() {
		t.Fatal("the refused boot restore reported the barrier unsealed")
	}
	host := resolveNoiseHost(f)
	for name, port := range map[string]int{"admin": f.adminPort, "grpc": f.grpcPort, "noise": f.bootstrapNoisePort} {
		if tcpBound(host, port) {
			t.Errorf("the %s port %d is bound after a refused boot restore", name, port)
		}
	}
}

func wantCredentialsRequired(t *testing.T, err error) {
	t.Helper()
	var target *BootRestoreUnsealCredentialsRequiredError
	if !errors.As(err, &target) || target.BackupID != "boot" {
		t.Fatalf("runStart = %v (%T), want *BootRestoreUnsealCredentialsRequiredError for backup boot", err, err)
	}
	if !strings.Contains(err.Error(), "--unseal-credentials-file") {
		t.Fatalf("refusal %q does not name --unseal-credentials-file", err)
	}
}

func wantOfflineUnsealRefused(t *testing.T, err error) {
	t.Helper()
	var target *OfflineUnsealError
	if !errors.As(err, &target) {
		t.Fatalf("runStart = %v (%T), want *OfflineUnsealError", err, err)
	}
}

// A raft node's boot restore (the shard restore initializeNode runs) also
// unseals offline: the barrier opens from the credentials file without the
// unseal listener, and the boot goes on to the restore, which here finds no
// backup.
func TestBootRestore_RaftSealedNodeUnsealsOffline(t *testing.T) {
	dataDir := sealedDataDir(t)
	window := noSealedWindow(t)
	var unsealed atomic.Bool
	var f *startFlags
	prevUnsealed := barrierUnsealed
	t.Cleanup(func() { barrierUnsealed = prevUnsealed })
	barrierUnsealed = func() {
		// The sealed-window hook only sees the unseal listener; a port
		// bound any other way before the restore is caught here.
		host := resolveNoiseHost(f)
		for name, port := range map[string]int{"admin": f.adminPort, "grpc": f.grpcPort, "noise": f.bootstrapNoisePort} {
			if tcpBound(host, port) {
				t.Errorf("unsealed: the %s port %d is bound before the shard restore ended", name, port)
			}
		}
		unsealed.Store(true)
	}

	p, err := drawDaemonPorts()
	if err != nil {
		t.Fatalf("draw ports: %v", err)
	}
	f = fullStartFlags(dataDir, p)
	f.sealConfig = sealedSystemConfig()
	f.backupDir, f.backupKeyDir, f.restoreBackupID = t.TempDir(), t.TempDir(), "absent"
	f.unsealCredentialsFile = writeUnsealCredentials(t, offlineUnsealPassphrase)
	err = runStartUntilExit(t, f)

	var refused *OfflineUnsealError
	var required *BootRestoreUnsealCredentialsRequiredError
	if err == nil || errors.As(err, &refused) || errors.As(err, &required) {
		t.Fatalf("runStart = %v (%T), want the shard restore's failure after an offline unseal", err, err)
	}
	if !unsealed.Load() {
		t.Fatalf("the barrier never reported the unseal before the restore failed: %v", err)
	}
	if window.Load() {
		t.Fatal("a raft boot restore opened the sealed-window unseal listener")
	}
}

// readUnsealCredentials returns the passphrase the unseal API takes: the
// bytes of the file or stdin, less one trailing line ending.
func TestReadUnsealCredentials(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name, content, want string
		wantErr             bool
	}{
		{"lf", "pass\n", "pass", false},
		{"crlf", "pass\r\n", "pass", false},
		{"bare", "pass", "pass", false},
		{"inner newline kept", "pa\nss\n", "pa\nss", false},
		{"empty", "", "", true},
		{"newline only", "\n", "", true},
		{"too large", strings.Repeat("x", maxUnsealCredentialsBytes+1), "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "-"))
			if err := os.WriteFile(path, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := readUnsealCredentials(path)
			if (err != nil) != tc.wantErr || string(got) != tc.want {
				t.Fatalf("readUnsealCredentials = %q, %v; want %q, error %v", got, err, tc.want, tc.wantErr)
			}
		})
	}
	if _, err := readUnsealCredentials(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("readUnsealCredentials of a missing file succeeded")
	}
	prev := unsealStdin
	t.Cleanup(func() { unsealStdin = prev })
	unsealStdin = strings.NewReader("from-stdin\n")
	if got, err := readUnsealCredentials(unsealCredentialsStdin); err != nil || string(got) != "from-stdin" {
		t.Fatalf("readUnsealCredentials(-) = %q, %v; want from-stdin", got, err)
	}
	if got := unsealCredentialsSource(unsealCredentialsStdin); got != "stdin" {
		t.Fatalf("source of - = %q, want stdin", got)
	}
}
