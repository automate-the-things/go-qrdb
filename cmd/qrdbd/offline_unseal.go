package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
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

// readUnsealCredentials reads the unseal passphrase from path, or from
// stdin for "-". One trailing line ending is dropped, so a file written by
// echo holds the same passphrase `qrdb barrier unseal --passphrase` sends.
func readUnsealCredentials(path string) ([]byte, error) {
	var r io.Reader
	if path == unsealCredentialsStdin {
		r = unsealStdin
	} else {
		fh, err := os.Open(path) //nolint:gosec // operator-named credentials file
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
// names. The returned node is threaded into the full boot as the sealed
// window's node is.
func unsealOffline(ctx context.Context, f *startFlags, bundle *TLSBundle, sub *sealSubsystem, ceremonyCA ceremony.CeremonyCA, carried *ceremony.CeremonyService, complianceAudit audit.AuditLogger) (*lifecycle.Node, error) {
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
