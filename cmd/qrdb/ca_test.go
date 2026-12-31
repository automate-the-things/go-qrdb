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

//go:build !integration

package main

import (
	"bytes"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/secure"
)

// TestCACmd_NoInfoOrBundle requires `ca info` and `ca bundle`, which printed
// the certificate list under another name, to be unregistered: Find resolves
// no further than the group and leaves the word unconsumed.
func TestCACmd_NoInfoOrBundle(t *testing.T) {
	for _, name := range []string{"info", "bundle"} {
		cmd, remaining, err := newRootCmd().Find([]string{"ca", name})
		if err != nil {
			t.Fatalf("Find(ca %s): %v", name, err)
		}
		if cmd.Name() != "ca" || len(remaining) != 1 || remaining[0] != name {
			t.Errorf("ca %s resolved to %q with remaining %v, want the ca group and [%q]", name, cmd.CommandPath(), remaining, name)
		}
	}
}

// TestCACmd_UnknownNameIsRefused executes the removed names, and one that
// never existed, and requires each to fail naming the word, with no help text
// on the output a script reads.
func TestCACmd_UnknownNameIsRefused(t *testing.T) {
	for _, name := range []string{"info", "bundle", "no-such-command"} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			root := newRootCmd()
			root.SetOut(&out)
			root.SetErr(&out)
			root.SetArgs([]string{"--output", "json", "ca", name})
			err := root.Execute()
			if err == nil {
				t.Fatalf("ca %s succeeded, want an unknown command error", name)
			}
			for _, want := range []string{"unknown command", name, "qrdb ca"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
			if out.Len() != 0 {
				t.Errorf("ca %s wrote output beside its error:\n%s", name, out.String())
			}
		})
	}
}

// TestCACmd_BareGroupPrintsHelp requires `qrdb ca` to print the group's help
// without connecting to a server.
func TestCACmd_BareGroupPrintsHelp(t *testing.T) {
	closeCLIClient()
	t.Cleanup(closeCLIClient)
	var out bytes.Buffer
	root := newRootCmd()
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs([]string{"--server", "unix://" + t.TempDir() + "/absent.sock", "ca"})
	if err := root.Execute(); err != nil {
		t.Fatalf("qrdb ca: %v", err)
	}
	if !strings.Contains(out.String(), "export-bundle") {
		t.Errorf("qrdb ca did not print the group's help:\n%s", out.String())
	}
	if baseClient != nil {
		t.Error("qrdb ca built a client; printing help needs no server")
	}
}

// TestRun_CAExitStatus requires a non-zero exit status for the removed names
// and zero for the bare group.
func TestRun_CAExitStatus(t *testing.T) {
	swapHardenProcess(t, func(*slog.Logger) (secure.ProcessHardening, error) { return 0, nil })
	orig := os.Args
	t.Cleanup(func() { os.Args = orig })
	for _, tc := range []struct {
		args []string
		want int
	}{
		{[]string{"qrdb", "ca"}, 0},
		{[]string{"qrdb", "ca", "info"}, 1},
		{[]string{"qrdb", "--output", "json", "ca", "info"}, 1},
		{[]string{"qrdb", "ca", "bundle"}, 1},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			os.Args = tc.args
			if code := run(); code != tc.want {
				t.Fatalf("exit status = %d, want %d", code, tc.want)
			}
		})
	}
}

// TestNewCACmd_GroupHelpDoesNotOverpromise guards against re-introducing
// the misleading group-level Long description for the "ca" command group.
func TestNewCACmd_GroupHelpDoesNotOverpromise(t *testing.T) {
	cmd := newCACmd()
	if strings.Contains(cmd.Long, "DN, fingerprint, validity") {
		t.Errorf("ca group Long must not advertise standalone CA metadata, which no subcommand delivers, got: %q", cmd.Long)
	}
	if strings.Contains(cmd.Long, "CA + chain") {
		t.Errorf("ca group Long must not advertise a standalone CA+chain bundle export, got: %q", cmd.Long)
	}
}
