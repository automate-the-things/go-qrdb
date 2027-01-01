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

package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

const (
	cliUnsealSecret = "unseal-secret"
	cliBackendPIN   = "backend-4821"
)

// newBackendPINBarrier returns a sealed barrier and the service over it. The
// service hands every backend PIN to a receiver that accepts cliBackendPIN and
// records what it got and whether the barrier was sealed then.
func newBackendPINBarrier(t *testing.T) (*seal.StorageBarrier, service.BarrierServicer, *[]string) {
	t.Helper()
	ctx := context.Background()
	// The deferred strategy checks the secret it is given; the bound one
	// opens the barrier for any.
	strategy := seal.NewDeferredSoftwareStrategy()
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "root-key", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := barrier.Initialize(ctx, seal.MustCredentials(ctx, []byte(cliUnsealSecret))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	got := new([]string)
	return barrier, service.NewBarrierService(barrier, service.WithBackendPinReceiver(func(_ context.Context, pin []byte) error {
		if barrier.IsSealed() {
			t.Error("the receiver was called before the barrier was open")
		}
		*got = append(*got, string(pin))
		if string(pin) != cliBackendPIN {
			return errors.New("wrong PIN")
		}
		return nil
	})), got
}

func TestBarrierUnsealCmd_BackendPIN(t *testing.T) {
	for name, source := range map[string]func(t *testing.T) (args []string, stdin string){
		"file": func(t *testing.T) ([]string, string) {
			return []string{"--backend-pin-file", testPINFile(t, cliBackendPIN)}, ""
		},
		"stdin": func(*testing.T) ([]string, string) { return []string{"--backend-pin-stdin"}, cliBackendPIN + "\n" },
	} {
		t.Run(name, func(t *testing.T) {
			barrier, svc, got := newBackendPINBarrier(t)
			run := func(secret string) error {
				args, stdin := source(t)
				root := newBarrierTestRoot(t, svc)
				root.SetIn(strings.NewReader(stdin))
				out, err := executeCommand(root, append([]string{"barrier", "unseal", "--passphrase", secret}, args...)...)
				if strings.Contains(out, cliBackendPIN) {
					t.Errorf("the output repeats the PIN: %q", out)
				}
				return err
			}
			if err := run("wrong"); err == nil || !barrier.IsSealed() || len(*got) != 0 {
				t.Fatalf("wrong secret: err %v, sealed %v, receiver calls %d; want a refusal, sealed, 0", err, barrier.IsSealed(), len(*got))
			}
			if err := run(cliUnsealSecret); err != nil {
				t.Fatalf("unseal: %v", err)
			}
			if barrier.IsSealed() || len(*got) != 1 || (*got)[0] != cliBackendPIN {
				t.Fatalf("sealed %v, receiver got %q; want an open barrier and the PIN once", barrier.IsSealed(), *got)
			}
		})
	}
}

// A refused PIN is a typed error with the barrier open, and the right one is
// given with a second command and no unseal secret.
func TestBarrierUnsealCmd_BackendPINRefusedThenAccepted(t *testing.T) {
	barrier, svc, _ := newBackendPINBarrier(t)
	_, err := executeCommand(newBarrierTestRoot(t, svc), "barrier", "unseal", "--passphrase", cliUnsealSecret,
		"--backend-pin-file", testPINFile(t, "wrong-7730"))
	var refused *seal.BackendPinRefusedError
	if !errors.As(err, &refused) || barrier.IsSealed() {
		t.Fatalf("err = %v, sealed %v; want *seal.BackendPinRefusedError and an open barrier", err, barrier.IsSealed())
	}
	if _, err := executeCommand(newBarrierTestRoot(t, svc), "barrier", "unseal",
		"--backend-pin-file", testPINFile(t, cliBackendPIN)); err != nil {
		t.Fatalf("second command: %v", err)
	}
}

// The PIN has two sources, a file and stdin: no flag takes its value, a
// positional argument is refused and the two sources exclude each other.
func TestBarrierUnsealCmd_BackendPINSources(t *testing.T) {
	cmd := newBarrierUnsealCmd()
	if cmd.Flags().Lookup("backend-pin") != nil {
		t.Fatal("--backend-pin takes the PIN as an argument's value")
	}
	for name, args := range map[string][]string{
		"value flag":   {"--backend-pin", cliBackendPIN},
		"positional":   {cliBackendPIN},
		"both sources": {"--backend-pin-stdin", "--backend-pin-file", testPINFile(t, cliBackendPIN)},
		"missing file": {"--backend-pin-file", t.TempDir() + "/none"},
	} {
		t.Run(name, func(t *testing.T) {
			barrier, svc, got := newBackendPINBarrier(t)
			root := newBarrierTestRoot(t, svc)
			root.SetIn(strings.NewReader(cliBackendPIN + "\n"))
			if _, err := executeCommand(root, append([]string{"barrier", "unseal", "--passphrase", cliUnsealSecret}, args...)...); err == nil {
				t.Fatal("the command was accepted")
			}
			if !barrier.IsSealed() || len(*got) != 0 {
				t.Fatalf("sealed %v, receiver calls %d; want a sealed barrier and none", barrier.IsSealed(), len(*got))
			}
		})
	}
}
