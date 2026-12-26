// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !integration

package main

import (
	"regexp"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// canonicalRootSubcommands lists the locked canonical command names
// that MUST appear at the qrdb root.
var canonicalRootSubcommands = []string{
	"init",
	"auth",
	"barrier",
	"ceremony",
	"ca",
	"bootstrap",
	"credential",
}

// canonicalInitFlags lists the canonical root-level init flag set
// (distinct from `barrier init`; the root verb runs the full ceremony).
var canonicalInitFlags = []string{
	"--so-pin-file",
	"--so-pin-stdin",
	"--user-pin-file",
	"--user-pin-stdin",
	"--barrier-strategy",
	"--shares",
	"--threshold",
	"--hostname",
	"--sans",
	"--so-username",
	"--so-csr",
	"--so-cert",
	"--so-chain",
}

// TestCanonicalSurface_RootHasInit verifies the root "init" command
// is registered.
func TestCanonicalSurface_RootHasInit(t *testing.T) {
	root := newRootCmd()
	if _, _, err := root.Find([]string{"init"}); err != nil {
		t.Fatalf("expected canonical 'init' command at qrdb root: %v", err)
	}
}

// TestCanonicalSurface_RootHasAllSubcommands verifies every canonical
// subcommand appears at the root.
func TestCanonicalSurface_RootHasAllSubcommands(t *testing.T) {
	root := newRootCmd()
	for _, name := range canonicalRootSubcommands {
		if _, _, err := root.Find([]string{name}); err != nil {
			t.Errorf("canonical command %q missing from qrdb root: %v", name, err)
		}
	}
}

// TestCanonicalSurface_InitFlagsExposed verifies the root-level init
// flag set is fully exposed.
func TestCanonicalSurface_InitFlagsExposed(t *testing.T) {
	root := newRootCmd()
	cmd, _, err := root.Find([]string{"init"})
	if err != nil {
		t.Fatalf("init not found: %v", err)
	}
	for _, name := range canonicalInitFlags {
		flag := cmd.Flags().Lookup(strings.TrimPrefix(name, "--"))
		if flag == nil {
			t.Errorf("canonical init flag %s missing", name)
		}
	}
}

// TestCanonicalSurface_NoCertsCommand verifies that "qrdb certs" (renamed
// to "ca") is no longer registered at all: an unknown command, not a
// redirect stub.
func TestCanonicalSurface_NoCertsCommand(t *testing.T) {
	root := newRootCmd()
	if _, _, err := root.Find([]string{"certs"}); err == nil {
		t.Fatal("qrdb certs must not be registered; use qrdb ca")
	}
}

// TestCanonicalSurface_NoCeremonyInit verifies that "qrdb ceremony init"
// (collapsed into the root "init" command) is no longer registered: Find
// resolves no further than "ceremony" itself, leaving "init" unconsumed,
// rather than matching a redirect stub subcommand.
func TestCanonicalSurface_NoCeremonyInit(t *testing.T) {
	root := newRootCmd()
	cmd, remaining, err := root.Find([]string{"ceremony", "init"})
	if err != nil {
		t.Fatalf("Find(ceremony init): %v", err)
	}
	if cmd.Name() != "ceremony" {
		t.Fatalf("resolved command = %q, want \"ceremony\" (init must not be a registered subcommand)", cmd.Name())
	}
	if len(remaining) != 1 || remaining[0] != "init" {
		t.Fatalf("remaining args = %v, want [\"init\"] unconsumed", remaining)
	}
}

// TestCanonicalSurface_BarrierInitIsRealVerb verifies that the canonical
// gold-standard surface exposes `barrier init` as a real verb (not a
// redirect). The four-CLI canonical surface treats `barrier init` as
// the barrier-only initializer, distinct from the root `init` which
// runs the full ceremony (barrier + CA + admin cert + roles).
func TestCanonicalSurface_BarrierInitIsRealVerb(t *testing.T) {
	root := newRootCmd()
	cmd, _, err := root.Find([]string{"barrier", "init"})
	if err != nil {
		t.Fatalf("barrier init not registered: %v", err)
	}
	if cmd.RunE == nil {
		t.Fatal("barrier init has no RunE; must be a real verb")
	}
	for _, name := range []string{"barrier-strategy", "passphrase", "so-pin-file", "so-pin-stdin", "user-pin-file", "user-pin-stdin"} {
		if cmd.Flags().Lookup(name) == nil {
			t.Errorf("barrier init missing --%s flag", name)
		}
	}
}

// TestCanonicalSurface_BarrierUnsealSecretOnly verifies that the
// canonical `barrier unseal` accepts ONLY --passphrase. Shamir share
// submission lives under the authenticated `barrier quorum submit` verb.
func TestCanonicalSurface_BarrierUnsealSecretOnly(t *testing.T) {
	root := newRootCmd()
	cmd, _, err := root.Find([]string{"barrier", "unseal"})
	if err != nil {
		t.Fatalf("barrier unseal not registered: %v", err)
	}
	if cmd.Flags().Lookup("passphrase") == nil {
		t.Error("barrier unseal --passphrase flag missing")
	}
	// Per the canonical surface, share submission is split out:
	// `barrier unseal` is passphrase only.
	if cmd.Flags().Lookup("share") != nil {
		t.Error("barrier unseal must NOT carry --share; use barrier quorum submit")
	}
	if cmd.Flags().Lookup("shares") != nil {
		t.Error("barrier unseal must NOT carry --shares; use barrier quorum submit")
	}
}

// helpCommandRef matches a command line that help text names: one written
// after the binary's name, or one opened by a quote character.
var helpCommandRef = regexp.MustCompile("(?:\\bqrdb |['\"`])([a-z][a-z0-9-]*(?: [a-z][a-z0-9-]*)+)")

// unregisteredHelpRefs returns the command lines named in text that start
// with a command of root and then name a subcommand its group does not have,
// and the number of command lines it checked.
func unregisteredHelpRefs(root *cobra.Command, text string) (bad []string, checked int) {
	for _, match := range helpCommandRef.FindAllStringSubmatch(text, -1) {
		cmd := root
		words := strings.Fields(match[1])
		for i, word := range words {
			if !cmd.HasSubCommands() {
				break
			}
			var next *cobra.Command
			for _, sub := range cmd.Commands() {
				if sub.Name() == word || sub.HasAlias(word) {
					next = sub
					break
				}
			}
			if next == nil {
				if i > 0 {
					bad = append(bad, strings.Join(words[:i+1], " "))
				}
				break
			}
			cmd = next
		}
		if cmd != root {
			checked++
		}
	}
	return bad, checked
}

// TestCanonicalSurface_HelpNamesOnlyRegisteredCommands walks every command
// and requires each command line its help names to be registered. The help of
// `barrier unseal` once sent Shamir operators to `barrier unseal-shares`,
// which no binary has.
func TestCanonicalSurface_HelpNamesOnlyRegisteredCommands(t *testing.T) {
	root := newRootCmd()
	checked := 0
	var walk func(cmd *cobra.Command)
	walk = func(cmd *cobra.Command) {
		bad, n := unregisteredHelpRefs(root, strings.Join([]string{cmd.Short, cmd.Long, cmd.Example}, "\n"))
		checked += n
		for _, ref := range bad {
			t.Errorf("help of %q names %q, which is not a registered command", cmd.CommandPath(), ref)
		}
		for _, sub := range cmd.Commands() {
			walk(sub)
		}
	}
	walk(root)
	if checked == 0 {
		t.Fatal("no command line was found in any help text; the pattern matches nothing")
	}
}

// TestCanonicalSurface_BarrierUnsealNamesShareCommand requires the help of
// `barrier unseal` to name the command that takes a holder's share.
func TestCanonicalSurface_BarrierUnsealNamesShareCommand(t *testing.T) {
	root := newRootCmd()
	cmd, _, err := root.Find([]string{"barrier", "unseal"})
	if err != nil {
		t.Fatalf("barrier unseal not registered: %v", err)
	}
	if !strings.Contains(cmd.Long, "barrier quorum submit --op unseal") {
		t.Errorf("barrier unseal help does not name the share command:\n%s", cmd.Long)
	}
	submit, remaining, err := root.Find([]string{"barrier", "quorum", "submit"})
	if err != nil || len(remaining) != 0 || submit.RunE == nil {
		t.Fatalf("barrier quorum submit is not a runnable command: remaining=%v err=%v", remaining, err)
	}
}

// TestCanonicalSurface_BootstrapHasDirect verifies the bootstrap group
// includes the new "direct" mode.
func TestCanonicalSurface_BootstrapHasDirect(t *testing.T) {
	root := newRootCmd()
	for _, mode := range []string{"auto", "dane", "noise", "spki", "direct"} {
		if _, _, err := root.Find([]string{"bootstrap", mode}); err != nil {
			t.Errorf("bootstrap %s missing: %v", mode, err)
		}
	}
}

// TestCanonicalSurface_AuthHasFactor verifies the auth group has the
// N-factor management surface.
func TestCanonicalSurface_AuthHasFactor(t *testing.T) {
	root := newRootCmd()
	for _, verb := range []string{"login", "factor"} {
		if _, _, err := root.Find([]string{"auth", verb}); err != nil {
			t.Errorf("auth %s missing: %v", verb, err)
		}
	}
	for _, verb := range []string{"list", "add", "remove", "rotate", "relabel"} {
		if _, _, err := root.Find([]string{"auth", "factor", verb}); err != nil {
			t.Errorf("auth factor %s missing: %v", verb, err)
		}
	}
}
