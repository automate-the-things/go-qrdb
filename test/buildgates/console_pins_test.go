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

package buildgates

// scripts/console-pins.sh pins the console release a webui build embeds
// (#3210). Its six values are one set: a version without its digest, or the
// signer of another release, pins nothing that stage-console.sh can check.

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

const (
	consolePinFile  = "scripts/console-pins.sh"
	consoleArtifact = "ghcr.io/automate-the-things/qrdb-console"
	consoleIssuer   = "https://token.actions.githubusercontent.com"
	consoleWorkflow = "https://github.com/automate-the-things/qrdb-console/.github/workflows/release.yml@refs/tags/v"
)

// consolePinNames are the names the pin file sets, each once.
var consolePinNames = []string{
	"CONSOLE_VERSION", "CONSOLE_ARTIFACT", "CONSOLE_DIGEST",
	"CONSOLE_BUNDLE_SHA256", "CONSOLE_SIGNER", "CONSOLE_SIGNER_ISSUER",
}

var (
	consoleVersionForm = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`)
	consoleDigestForm  = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	consoleSumForm     = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// consolePinFaults returns what keeps content, a console pin file, from being
// one well-formed set.
func consolePinFaults(content string) []string {
	var faults []string
	pins := map[string]string{}
	for i, line := range strings.Split(content, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		if _, twice := pins[name]; twice {
			faults = append(faults, fmt.Sprintf("line %d sets %s again", i+1, name))
		}
		// make and sh read the file, so a value is one plain word to both.
		if !ok || value == "" || strings.ContainsAny(value, " \t\"'$`\\;&|<>()#") {
			faults = append(faults, fmt.Sprintf("line %d is not NAME=value with a plain value: %q", i+1, line))
		}
		pins[name] = value
	}
	for _, name := range consolePinNames {
		if _, ok := pins[name]; !ok {
			faults = append(faults, name+" is not set")
		}
	}
	if len(pins) > len(consolePinNames) {
		faults = append(faults, fmt.Sprintf("%d names are set, want %d", len(pins), len(consolePinNames)))
	}
	want := func(name string, good bool, form string) {
		if !good {
			faults = append(faults, fmt.Sprintf("%s is %q, want %s", name, pins[name], form))
		}
	}
	want("CONSOLE_ARTIFACT", pins["CONSOLE_ARTIFACT"] == consoleArtifact, consoleArtifact)
	want("CONSOLE_SIGNER_ISSUER", pins["CONSOLE_SIGNER_ISSUER"] == consoleIssuer, consoleIssuer)
	version := pins["CONSOLE_VERSION"]
	if version == "none" {
		for _, name := range []string{"CONSOLE_DIGEST", "CONSOLE_BUNDLE_SHA256", "CONSOLE_SIGNER"} {
			want(name, pins[name] == "none", "none, as CONSOLE_VERSION is")
		}
		return faults
	}
	want("CONSOLE_VERSION", consoleVersionForm.MatchString(version), "none or a version without a v")
	want("CONSOLE_DIGEST", consoleDigestForm.MatchString(pins["CONSOLE_DIGEST"]), "sha256: and 64 hex digits")
	want("CONSOLE_BUNDLE_SHA256", consoleSumForm.MatchString(pins["CONSOLE_BUNDLE_SHA256"]), "64 hex digits")
	want("CONSOLE_SIGNER", pins["CONSOLE_SIGNER"] == consoleWorkflow+version, consoleWorkflow+version)
	return faults
}

func TestConsolePins_AreOneWellFormedSet(t *testing.T) {
	content, err := openRepo(t).ReadFile(consolePinFile)
	if err != nil {
		t.Fatalf("read the console pins: %v", err)
	}
	for _, fault := range consolePinFaults(string(content)) {
		t.Errorf("%s: %s", consolePinFile, fault)
	}
}

// TestConsolePins_AreOneWellFormedSet_CanFail proves the check takes a pinned
// release and refuses each way a set can be broken.
func TestConsolePins_AreOneWellFormedSet_CanFail(t *testing.T) {
	hex := strings.Repeat("0123456789abcdef", 4)
	pinned := strings.Join([]string{
		"# a comment",
		"CONSOLE_VERSION=1.2.3-rc.1",
		"CONSOLE_ARTIFACT=" + consoleArtifact,
		"CONSOLE_DIGEST=sha256:" + hex,
		"CONSOLE_BUNDLE_SHA256=" + hex,
		"CONSOLE_SIGNER=" + consoleWorkflow + "1.2.3-rc.1",
		"CONSOLE_SIGNER_ISSUER=" + consoleIssuer,
		"",
	}, "\n")
	if faults := consolePinFaults(pinned); len(faults) != 0 {
		t.Fatalf("a pinned release is refused: %q", faults)
	}
	for name, change := range map[string][2]string{
		"a line is missing":            {"CONSOLE_DIGEST=sha256:" + hex + "\n", ""},
		"a name is set twice":          {"# a comment", "CONSOLE_VERSION=1.2.3-rc.1"},
		"another name is set":          {"# a comment", "CONSOLE_TAG=v1"},
		"the version has a v":          {"VERSION=1.2.3-rc.1", "VERSION=v1.2.3-rc.1"},
		"the version is none alone":    {"VERSION=1.2.3-rc.1", "VERSION=none"},
		"the digest is none":           {"CONSOLE_DIGEST=sha256:" + hex, "CONSOLE_DIGEST=none"},
		"the checksum has a prefix":    {"SHA256=" + hex, "SHA256=sha256:" + hex},
		"the artifact has a tag":       {consoleArtifact, consoleArtifact + ":v1"},
		"the signer is another tag's":  {"tags/v1.2.3-rc.1", "tags/v1.2.2"},
		"the signer is another repo's": {"qrdb-console/.github", "other/.github"},
		"the issuer is another":        {consoleIssuer, "https://example.com"},
		"a value runs a command":       {"VERSION=1.2.3-rc.1", "VERSION=$(id)"},
	} {
		broken := strings.Replace(pinned, change[0], change[1], 1)
		if broken == pinned {
			t.Fatalf("%s: the case changes nothing", name)
		}
		if faults := consolePinFaults(broken); len(faults) == 0 {
			t.Errorf("%s: the set is accepted", name)
		}
	}
}
