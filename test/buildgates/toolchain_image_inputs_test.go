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

package buildgates

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// #2177: CI pulls the toolchain image from ghcr.io by its tag, the content
// hash of its inputs (`make -s toolchain-image`), and builds it only on a
// miss. A file the toolchain's stages copy from the build context that the
// hash does not cover would let a pull hand out an image built from other
// inputs, so the hash must cover every such file and every file in the
// devcontainer directory.

const toolchainTarget = "toolchain"

// toolchainStageClosure returns the Dockerfile stages the target stage is
// built from: its FROM parent and every COPY --from source, transitively.
func toolchainStageClosure(src, target string) []string {
	parents := map[string][]string{}
	cur := ""
	for _, ins := range dockerInstructions(src) {
		fields := strings.Fields(ins)
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			args := slices.DeleteFunc(slices.Clone(fields[1:]), func(f string) bool { return strings.HasPrefix(f, "--") })
			cur = ""
			if len(args) == 3 && strings.EqualFold(args[1], "AS") {
				cur = args[2]
				parents[cur] = append(parents[cur], args[0])
			}
		case "COPY", "ADD":
			for _, f := range fields[1:] {
				if from, ok := strings.CutPrefix(f, "--from="); ok && cur != "" {
					parents[cur] = append(parents[cur], from)
				}
			}
		}
	}
	var out []string
	var walk func(string)
	walk = func(s string) {
		if _, ok := parents[s]; !ok || slices.Contains(out, s) {
			return
		}
		out = append(out, s)
		for _, p := range parents[s] {
			walk(p)
		}
	}
	walk(target)
	return out
}

// toolchainContextCopies returns the build-context paths the given stages
// COPY or ADD (no --from), as written in the Dockerfile.
func toolchainContextCopies(src string, stages []string) []string {
	var out []string
	cur := ""
	for _, ins := range dockerInstructions(src) {
		fields := strings.Fields(ins)
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			cur = ""
			if n := len(fields); n >= 3 && strings.EqualFold(fields[n-2], "AS") {
				cur = fields[n-1]
			}
		case "COPY", "ADD":
			if !slices.Contains(stages, cur) {
				continue
			}
			if slices.ContainsFunc(fields[1:], func(f string) bool { return strings.HasPrefix(f, "--from=") }) {
				continue // a stage's output, not the build context
			}
			args := slices.DeleteFunc(slices.Clone(fields[1:]), func(f string) bool { return strings.HasPrefix(f, "--") })
			if len(args) < 2 {
				continue
			}
			for _, a := range args[:len(args)-1] {
				out = append(out, filepath.Clean(strings.TrimSuffix(a, "*")))
			}
		}
	}
	return out
}

// makeVar prints a Makefile variable's value through an --eval probe target.
func makeVar(t *testing.T, root, name string) string {
	t.Helper()
	cmd := exec.Command("make", "-s", "--eval", "_buildgates_print_var: ; @printf '%s' '$("+name+")'", "_buildgates_print_var") // #nosec G204 -- name is this file's own variable name
	cmd.Dir = root
	var out, errOut bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("make %s: %v: %s", name, err, errOut.String())
	}
	return out.String()
}

func TestToolchainStageClosure(t *testing.T) {
	src := "FROM a AS trivy\nFROM g AS tools\nCOPY --from=trivy /x /y\nFROM g AS modules\nFROM g AS base\n" +
		"COPY --from=modules /m /m\nFROM base AS toolchain\nCOPY --from=tools /out/ /bin/\nFROM base AS integration\nCOPY . ./\n"
	got := toolchainStageClosure(src, "toolchain")
	slices.Sort(got)
	if want := []string{"base", "modules", "toolchain", "tools", "trivy"}; !slices.Equal(got, want) {
		t.Fatalf("closure = %v, want %v", got, want)
	}
	copies := toolchainContextCopies(src+"FROM g AS x\nCOPY y z\n", got)
	if len(copies) != 0 {
		t.Fatalf("copies = %v, want none (integration and x are outside the closure)", copies)
	}
	copies = toolchainContextCopies("FROM g AS modules\nCOPY go.mod go.sum* ./\nCOPY --chown=0:0 a/b.sh /t\n", []string{"modules"})
	if want := []string{"go.mod", "go.sum", "a/b.sh"}; !slices.Equal(copies, want) {
		t.Fatalf("copies = %v, want %v", copies, want)
	}
}

func TestToolchainImageTagCoversItsInputs(t *testing.T) {
	root := repoRoot(t)
	data, err := os.ReadFile(filepath.Join(root, ciImageDockerfile))
	if err != nil {
		t.Fatalf("read %s: %v", ciImageDockerfile, err)
	}
	stages := toolchainStageClosure(string(data), toolchainTarget)
	if !slices.Contains(stages, "base") {
		t.Fatalf("%s: the %s stage no longer descends from base (closure %v); revisit this gate", ciImageDockerfile, toolchainTarget, stages)
	}
	inputs := strings.Fields(makeVar(t, root, "TOOLCHAIN_INPUTS"))
	if len(inputs) == 0 {
		t.Fatal("TOOLCHAIN_INPUTS is empty")
	}

	var required []string
	for _, c := range toolchainContextCopies(string(data), stages) {
		if c == "." {
			t.Fatalf("%s: a stage of %s copies the whole build context; its tag cannot be an input hash", ciImageDockerfile, toolchainTarget)
		}
		required = append(required, c)
	}
	entries, err := os.ReadDir(filepath.Join(root, filepath.Dir(ciImageDockerfile)))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			required = append(required, filepath.Join(filepath.Dir(ciImageDockerfile), e.Name()))
		}
	}
	for _, r := range required {
		if !slices.Contains(inputs, r) {
			t.Errorf("TOOLCHAIN_INPUTS lacks %s, which the %s image is built from: a change to it would keep pulling the old image", r, toolchainTarget)
		}
	}
	for _, in := range inputs {
		if _, err := os.Stat(filepath.Join(root, in)); err != nil {
			t.Errorf("TOOLCHAIN_INPUTS names %s, which does not exist: %v", in, err)
		}
	}

	// The tag is the hash of exactly those files, names and contents.
	var list bytes.Buffer
	for _, in := range inputs {
		b, err := os.ReadFile(filepath.Join(root, in))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(b)
		list.WriteString(hex.EncodeToString(sum[:]) + "  " + in + "\n")
	}
	outer := sha256.Sum256(list.Bytes())
	want := "qrdb-toolchain:" + hex.EncodeToString(outer[:])[:16]
	if got := makeVar(t, root, "TOOLCHAIN_IMAGE"); got != want {
		t.Errorf("TOOLCHAIN_IMAGE = %s, want %s (the hash of TOOLCHAIN_INPUTS)", got, want)
	}
}
