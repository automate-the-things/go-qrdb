package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/util/pinfile"
)

// A boot restore (--restore-backup-id) on a sealed node unseals offline:
// the unseal passphrase comes from --unseal-credentials-file (a path, or -
// for stdin) and goes through the same BarrierService.BarrierUnseal the
// unseal API calls, before any listener opens. It never falls back to the
// sealed-window unseal listener, which would serve the node before the
// restore ends (docs/plans/1777.md F18, Tenant 12-07 16:35Z option (b)).
// It applies to both modes: the standalone boot restore and the raft
// shard restore both run after the unseal.

// unsealCredentialsStdin is the path value that reads the credentials
// from stdin.
const unsealCredentialsStdin = "-"

// maxUnsealCredentialsBytes bounds the credentials read; a passphrase
// never comes near it.
const maxUnsealCredentialsBytes = 64 << 10

// unsealStdin is the reader "-" reads; tests replace it.
var unsealStdin io.Reader = os.Stdin

// BootRestoreUnsealCredentialsRequiredError refuses a boot restore on a
// sealed node started without --unseal-credentials-file.
type BootRestoreUnsealCredentialsRequiredError struct {
	BackupID string
}

// maxRestorePINBytes bounds a boot-restore PIN file, as qrdb bounds its own.
const maxRestorePINBytes = 1024

// errEmptyRestorePIN reports a boot-restore PIN file that holds no PIN.
var errEmptyRestorePIN = errors.New("the PIN file is empty")

// readRestorePIN reads a boot-restore PIN file through pinfile.Read (a
// regular file private to the caller, never through a symlink) and refuses
// an empty PIN; the caller wipes the result.
func readRestorePIN(path string) ([]byte, error) {
	pin, err := pinfile.Read(path, maxRestorePINBytes)
	if err != nil {
		return nil, fmt.Errorf("read PIN file %s: %w", path, err)
	}
	if len(pin) == 0 {
		return nil, fmt.Errorf("read PIN file %s: %w", path, errEmptyRestorePIN)
	}
	return pin, nil
}

func (e *BootRestoreUnsealCredentialsRequiredError) Error() string {
	return fmt.Sprintf("boot restore of backup %q: the system barrier is sealed and --unseal-credentials-file is not set; "+
		"pass the unseal passphrase in a file (or - for stdin): a boot restore unseals offline and never opens the unseal listener", e.BackupID)
}

// OfflineUnsealError wraps a failed offline unseal: the credentials could
// not be read, or the barrier refused them.
type OfflineUnsealError struct {
	Source string
	Err    error
}

func (e *OfflineUnsealError) Error() string {
	return fmt.Sprintf("boot restore offline unseal with credentials from %s: %v", e.Source, e.Err)
}

func (e *OfflineUnsealError) Unwrap() error { return e.Err }

// errEmptyUnsealCredentials reports an empty credentials source.
var errEmptyUnsealCredentials = errors.New("unseal credentials are empty")

// errEmptyRestorePIN reports an empty --restore-so-pin-file or
// --restore-user-pin-file: pinfile.Read returns an empty file as an empty
// PIN, and the ceremony must never be reached with one.
var errEmptyRestorePIN = errors.New("PIN file is empty")

// readUnsealCredentials reads the unseal passphrase from path, or from
// stdin for "-". One trailing line ending is dropped, so a file written by
// echo holds the same passphrase `qrdb barrier unseal --passphrase` sends.
func readUnsealCredentials(path string) ([]byte, error) {
	var r io.Reader
	if path == unsealCredentialsStdin {
		r = unsealStdin
	} else {
		fh, err := os.Open(filepath.Clean(path))
		if err != nil {
			return nil, err
		}
		defer func() { _ = fh.Close() }()
		r = fh
	}
	secret, err := io.ReadAll(io.LimitReader(r, maxUnsealCredentialsBytes+1))
	if err != nil {
		secure.Wipe(secret)
		return nil, err
	}
	if len(secret) > maxUnsealCredentialsBytes {
		secure.Wipe(secret)
		return nil, fmt.Errorf("unseal credentials exceed %d bytes", maxUnsealCredentialsBytes)
	}
	switch {
	case bytes.HasSuffix(secret, []byte("\r\n")):
		secure.Wipe(secret[len(secret)-2:])
		secret = secret[:len(secret)-2]
	case bytes.HasSuffix(secret, []byte("\n")):
		secure.Wipe(secret[len(secret)-1:])
		secret = secret[:len(secret)-1]
	}
	if len(secret) == 0 {
		return nil, errEmptyUnsealCredentials
	}
	return secret, nil
}

// unsealCredentialsSource names the credentials source in errors.
func unsealCredentialsSource(path string) string {
	if path == unsealCredentialsStdin {
		return "stdin"
	}
	return path
}

// unsealOffline unseals the sealed system barrier of a boot restore
// without a listener: it builds the sealed window's seal services and
// calls their BarrierUnseal with the credentials --unseal-credentials-file
// names. A barrier that is not initialized yet (a restore onto an emptied
// data directory) is initialized and bootstrapped offline instead
// (bootstrapOffline). The returned node is threaded into the full boot as
// the sealed window's node is.
func unsealOffline(ctx context.Context, f *startFlags, bundle *TLSBundle, sub *sealSubsystem, ceremonyCA ceremony.CeremonyCA, carried *ceremony.CeremonyService, complianceAudit audit.AuditLogger) (*lifecycle.Node, error) {
	initialized, err := sub.SealBarrier.Initialized(ctx)
	if err != nil {
		return nil, &OfflineUnsealError{Source: "the system barrier", Err: err}
	}
	if !initialized {
		return bootstrapOffline(ctx, f, bundle, sub, ceremonyCA, carried, complianceAudit)
	}
	if f.unsealCredentialsFile == "" {
		return nil, &BootRestoreUnsealCredentialsRequiredError{BackupID: f.restoreBackupID}
	}
	source := unsealCredentialsSource(f.unsealCredentialsFile)
	secret, err := readUnsealCredentials(f.unsealCredentialsFile)
	if err != nil {
		return nil, &OfflineUnsealError{Source: source, Err: err}
	}
	defer secure.Wipe(secret)
	sealNode, err := buildSealWindowNode(ctx, f, bundle, sub, ceremonyCA, carried, complianceAudit)
	if err != nil {
		return nil, err
	}
	if err := sealNode.Barrier.BarrierUnseal(ctx, secret); err != nil {
		return nil, &OfflineUnsealError{Source: source, Err: err}
	}
	return sealNode, nil
}

// Flags a boot restore onto an uninitialized system barrier reads
// (Owner question 3 of docs/plans/1777.md, option (a)).
const (
	flagUnsealCredentialsFile = "--unseal-credentials-file"
	flagRestoreAdminCertFile  = "--restore-admin-cert-file"
	flagRestoreSOPINFile      = "--restore-so-pin-file"
	flagRestoreUserPINFile    = "--restore-user-pin-file"
)

// maxRestoreAdminCertBytes bounds the admin certificate file a boot
// restore reads.
const maxRestoreAdminCertBytes = 64 << 10

// BootRestoreBootstrapFlagRequiredError refuses a boot restore onto an
// uninitialized system barrier (an emptied data directory) when a flag the
// offline bootstrap needs is not set.
type BootRestoreBootstrapFlagRequiredError struct {
	BackupID string
	Flag     string
}

func (e *BootRestoreBootstrapFlagRequiredError) Error() string {
	return fmt.Sprintf("boot restore of backup %q: the system barrier is not initialized and %s is not set; "+
		"a boot restore onto an empty data directory initializes the barrier offline and runs the bootstrap ceremony "+
		"with the operator's own admin certificate (%s, %s, %s) before any listener opens",
		e.BackupID, e.Flag, flagRestoreAdminCertFile, flagRestoreSOPINFile, flagRestoreUserPINFile)
}

// BootRestoreBootstrapError refuses the offline bootstrap of an
// uninitialized system barrier: Flag names the flag whose value was
// refused, or is empty when the ceremony failed for another reason.
type BootRestoreBootstrapError struct {
	Flag string
	Err  error
}

func (e *BootRestoreBootstrapError) Error() string {
	if e.Flag == "" {
		return fmt.Sprintf("boot restore offline bootstrap: %v", e.Err)
	}
	return fmt.Sprintf("boot restore offline bootstrap: %s: %v", e.Flag, e.Err)
}

func (e *BootRestoreBootstrapError) Unwrap() error { return e.Err }

// BootRestoreBootstrapStrategyError refuses the offline bootstrap under a
// seal strategy whose initialization leaves the barrier sealed (M-of-N
// custody): the restore cannot run before officers unseal it, and that
// needs a listener.
type BootRestoreBootstrapStrategyError struct {
	Strategy string
}

func (e *BootRestoreBootstrapStrategyError) Error() string {
	return fmt.Sprintf("boot restore offline bootstrap: seal strategy %q leaves an initialized barrier sealed until officers unseal it; "+
		"initialize the node first, then boot the restore", e.Strategy)
}

// errNoAdminCertificate reports an admin certificate file holding no PEM
// CERTIFICATE block.
var errNoAdminCertificate = errors.New("no PEM CERTIFICATE block")

// bootstrapOffline initializes an uninitialized system barrier and runs the
// single-admin bootstrap ceremony with the operator's own admin certificate
// (the bring-your-own-certificate path), all before the restore and before
// any listener opens: the ceremony a sealed-window listener would have
// taken over the API, run in-process from files. The passphrase comes from
// --unseal-credentials-file (not needed under the "none" strategy).
func bootstrapOffline(ctx context.Context, f *startFlags, bundle *TLSBundle, sub *sealSubsystem, ceremonyCA ceremony.CeremonyCA, carried *ceremony.CeremonyService, complianceAudit audit.AuditLogger) (*lifecycle.Node, error) {
	strategy := seal.StrategyID(f.sealConfig.Strategy)
	if strategy == "" {
		strategy = seal.StrategyPassphrase
	}
	if strategy == seal.StrategyShamir {
		return nil, &BootRestoreBootstrapStrategyError{Strategy: string(strategy)}
	}
	required := []struct{ flag, value string }{
		{flagUnsealCredentialsFile, f.unsealCredentialsFile},
		{flagRestoreAdminCertFile, f.restoreAdminCertFile},
		{flagRestoreSOPINFile, f.restoreSOPINFile},
		{flagRestoreUserPINFile, f.restoreUserPINFile},
	}
	if strategy == seal.StrategyNone {
		required = required[1:] // the "none" strategy takes no secret
	}
	for _, r := range required {
		if r.value == "" {
			return nil, &BootRestoreBootstrapFlagRequiredError{BackupID: f.restoreBackupID, Flag: r.flag}
		}
	}

	adminCertPEM, err := readRestoreAdminCert(f.restoreAdminCertFile)
	if err != nil {
		return nil, &BootRestoreBootstrapError{Flag: flagRestoreAdminCertFile, Err: err}
	}
	// The PIN files pass the same private-file check qrdb applies to its
	// --so-pin-file and --user-pin-file (pkg/util/pinfile).
	soPIN, err := readRestorePIN(f.restoreSOPINFile)
	if err != nil {
		return nil, &BootRestoreBootstrapError{Flag: flagRestoreSOPINFile, Err: err}
	}
	defer secure.Wipe(soPIN)
	userPIN, err := readRestorePIN(f.restoreUserPINFile)
	if err != nil {
		return nil, &BootRestoreBootstrapError{Flag: flagRestoreUserPINFile, Err: err}
	}
	defer secure.Wipe(userPIN)
	var secret *secure.Buffer
	if strategy != seal.StrategyNone {
		raw, err := readUnsealCredentials(f.unsealCredentialsFile)
		if err != nil {
			return nil, &BootRestoreBootstrapError{Flag: flagUnsealCredentialsFile, Err: err}
		}
		// NewBufferFromBytes takes raw and wipes it.
		if secret, err = secure.NewBufferFromBytes(raw); err != nil {
			return nil, &BootRestoreBootstrapError{Flag: flagUnsealCredentialsFile, Err: err}
		}
		defer secret.Destroy()
	}

	sealNode, err := buildSealWindowNode(ctx, f, bundle, sub, ceremonyCA, carried, complianceAudit)
	if err != nil {
		return nil, err
	}
	if _, err := sealNode.Ceremony.CeremonyInitialize(ctx, ceremonyCA, &service.CeremonyInitializeOptions{
		SOPin:        string(soPIN),
		UserPin:      string(userPIN),
		AdminCertPEM: string(adminCertPEM),
		Secret:       secret,
	}); err != nil {
		return nil, &BootRestoreBootstrapError{Flag: bootstrapRefusedFlag(err), Err: err}
	}
	if sub.SealBarrier.IsSealed() {
		return nil, &BootRestoreBootstrapError{Err: errBootstrapLeftSealed}
	}
	return sealNode, nil
}

// readRestorePIN reads a restore PIN file through pinfile.Read, the private-file
// check qrdb applies to its own PIN files, and refuses an empty one.
func readRestorePIN(path string) ([]byte, error) {
	pin, err := pinfile.Read(path, maxRestorePINBytes)
	if err != nil {
		return nil, err
	}
	if len(pin) == 0 {
		return nil, errEmptyRestorePIN
	}
	return pin, nil
}

// errBootstrapLeftSealed reports a ceremony that returned without bringing
// the system barrier up, which no single-admin bootstrap should do.
var errBootstrapLeftSealed = errors.New("the bootstrap ceremony left the system barrier sealed")

// bootstrapRefusedFlag names the flag a ceremony refusal points at, or ""
// when the refusal is not about one flag's value.
func bootstrapRefusedFlag(err error) string {
	var rejected *ceremony.AdminCredentialRejectedError
	switch {
	case errors.As(err, &rejected):
		return flagRestoreAdminCertFile
	case errors.Is(err, ceremony.ErrInvalidSOPIN):
		return flagRestoreSOPINFile
	case errors.Is(err, ceremony.ErrInvalidUserPIN):
		return flagRestoreUserPINFile
	}
	return ""
}

// readRestoreAdminCert reads the operator's admin certificate and refuses
// a file that holds no parseable PEM certificate.
func readRestoreAdminCert(path string) ([]byte, error) {
	fh, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	defer func() { _ = fh.Close() }()
	data, err := io.ReadAll(io.LimitReader(fh, maxRestoreAdminCertBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxRestoreAdminCertBytes {
		return nil, fmt.Errorf("admin certificate exceeds %d bytes", maxRestoreAdminCertBytes)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, errNoAdminCertificate
	}
	if _, err := x509.ParseCertificate(block.Bytes); err != nil {
		return nil, err
	}
	return data, nil
}
