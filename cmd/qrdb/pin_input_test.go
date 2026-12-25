// Copyright 2026 Jeremy Hahn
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

//go:build unix

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// pinTestCmd is a bare command whose stdin is in.
func pinTestCmd(in io.Reader) *cobra.Command {
	cmd := &cobra.Command{Use: "pin-test"}
	cmd.SetIn(in)
	cmd.SetErr(io.Discard)
	return cmd
}

func writeModeFile(t *testing.T, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pin")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

// leakProbePIN is the PIN the leak checks look for in an error. A
// refusal names the PIN file's path, and a digits-only PIN can occur in
// the random digits of a t.TempDir() name; '#', '~' and ':' never do.
const leakProbePIN = "pin#leak~probe:"

func TestReadPINFile_RefusesGroupOrOtherAccess(t *testing.T) {
	for _, mode := range []os.FileMode{0o640, 0o604, 0o660, 0o644, 0o610, 0o601} {
		p := &pinInput{flag: "so-pin", label: "SO PIN", file: writeModeFile(t, leakProbePIN+"\n", mode)}
		_, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinRequired)
		var pe *PINInputError
		if !errors.As(err, &pe) || !strings.Contains(pe.Reason, "group or other") {
			t.Fatalf("mode %04o: want PINInputError for group/other access, got %v", mode, err)
		}
		if strings.Contains(err.Error(), leakProbePIN) {
			t.Fatalf("mode %04o: error leaks the PIN: %v", mode, err)
		}
	}
}

func TestReadPINFile_AcceptsOwnerOnlyModes(t *testing.T) {
	for _, mode := range []os.FileMode{0o600, 0o400} {
		p := &pinInput{flag: "so-pin", label: "SO PIN", file: writeModeFile(t, "1234\n", mode)}
		pin, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinRequired)
		if err != nil || string(pin) != "1234" {
			t.Fatalf("mode %04o: got %q, %v", mode, pin, err)
		}
	}
}

func TestReadPINFile_RefusesSymlinkDirAndMissing(t *testing.T) {
	dir := t.TempDir()
	target := testPINFile(t, "1234")
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{
		"symlink": link,
		"dir":     sub,
		"missing": filepath.Join(dir, "absent"),
	} {
		p := &pinInput{flag: "so-pin", label: "SO PIN", file: path}
		_, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinRequired)
		var pe *PINInputError
		if !errors.As(err, &pe) {
			t.Fatalf("%s: want PINInputError, got %v", name, err)
		}
	}
}

func TestReadPINFile_RefusesOtherOwner(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("chown to another uid needs root")
	}
	path := testPINFile(t, "1234")
	if err := os.Chown(path, 65534, 65534); err != nil {
		t.Skipf("chown: %v", err)
	}
	p := &pinInput{flag: "so-pin", label: "SO PIN", file: path}
	_, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinRequired)
	var pe *PINInputError
	if !errors.As(err, &pe) || !strings.Contains(pe.Reason, "owned by") {
		t.Fatalf("want owner refusal, got %v", err)
	}
}

func TestReadPINFile_StripsOneTrailingNewline(t *testing.T) {
	cases := map[string]string{
		"1234":     "1234",
		"1234\n":   "1234",
		"1234\r\n": "1234",
		"1234\n\n": "1234\n",
		"12 34\n":  "12 34",
	}
	for content, want := range cases {
		p := &pinInput{flag: "user-pin", label: "User PIN", file: writeModeFile(t, content, 0o600)}
		pin, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinRequired)
		if err != nil || string(pin) != want {
			t.Fatalf("content %q: got %q, %v; want %q", content, pin, err, want)
		}
	}
}

func TestReadPINFile_RefusesEmptyAndOversize(t *testing.T) {
	for name, content := range map[string]string{
		"empty":    "",
		"newline":  "\n",
		"oversize": strings.Repeat("a", maxPINBytes+1),
	} {
		p := &pinInput{flag: "so-pin", label: "SO PIN", file: writeModeFile(t, content, 0o600)}
		_, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinOptional)
		var pe *PINInputError
		if !errors.As(err, &pe) {
			t.Fatalf("%s: want PINInputError, got %v", name, err)
		}
	}
	p := &pinInput{flag: "so-pin", label: "SO PIN", file: writeModeFile(t, strings.Repeat("a", maxPINBytes)+"\r\n", 0o600)}
	if pin, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinRequired); err != nil || len(pin) != maxPINBytes {
		t.Fatalf("max-size PIN: len %d, %v", len(pin), err)
	}
}

func TestReadPINStdin_OneLine(t *testing.T) {
	in := strings.NewReader("5678\r\nrest-of-stdin\n")
	p := &pinInput{flag: "so-pin", label: "SO PIN", stdin: true}
	pin, err := readPIN(pinTestCmd(in), p, pinRequired)
	if err != nil || string(pin) != "5678" {
		t.Fatalf("got %q, %v", pin, err)
	}
	rest, _ := io.ReadAll(in)
	if string(rest) != "rest-of-stdin\n" {
		t.Fatalf("stdin read past the line: rest %q", rest)
	}
	// EOF without a newline is one line too.
	pin, err = readPIN(pinTestCmd(strings.NewReader("90")), p, pinRequired)
	if err != nil || string(pin) != "90" {
		t.Fatalf("EOF line: got %q, %v", pin, err)
	}
	// An empty line is refused, not taken as "no PIN".
	_, err = readPIN(pinTestCmd(strings.NewReader("\n")), p, pinOptional)
	var pe *PINInputError
	if !errors.As(err, &pe) {
		t.Fatalf("empty stdin line: want PINInputError, got %v", err)
	}
	_, err = readPIN(pinTestCmd(strings.NewReader(strings.Repeat("b", maxPINBytes+1))), p, pinRequired)
	if !errors.As(err, &pe) {
		t.Fatalf("oversize stdin: want PINInputError, got %v", err)
	}
}

// TestReadPINStdin_Canceled: canceling the command context (SIGINT or
// SIGTERM through signal.NotifyContext in main) ends a --<pin>-stdin
// read that is waiting for the rest of the line, with a PINInputError
// matching context.Canceled and no PIN.
func TestReadPINStdin_Canceled(t *testing.T) {
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := pinTestCmd(pr)
	cmd.SetContext(ctx)
	type result struct {
		pin []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		pin, err := readPIN(cmd, &pinInput{flag: "so-pin", label: "SO PIN", stdin: true}, pinRequired)
		done <- result{pin, err}
	}()
	// io.Pipe's Write returns once the reader has consumed every byte,
	// so the partial PIN is in the read buffer when cancel runs.
	if _, err := io.WriteString(pw, "12"); err != nil {
		t.Fatal(err)
	}
	cancel()
	r := <-done
	var pe *PINInputError
	if !errors.As(r.err, &pe) || !errors.Is(r.err, context.Canceled) {
		t.Fatalf("want PINInputError wrapping context.Canceled, got %v", r.err)
	}
	if pe.Reason != "canceled" || pe.Source != "stdin" || r.pin != nil {
		t.Fatalf("reason %q source %q pin %q", pe.Reason, pe.Source, r.pin)
	}
}

// TestReadPINStdin_CanceledBeforeRead: a context already done reads
// nothing from stdin.
func TestReadPINStdin_CanceledBeforeRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	in := strings.NewReader("1234\n")
	cmd := pinTestCmd(in)
	cmd.SetContext(ctx)
	_, err := readPIN(cmd, &pinInput{flag: "so-pin", label: "SO PIN", stdin: true}, pinRequired)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if in.Len() != len("1234\n") {
		t.Fatalf("canceled read consumed stdin: %d bytes left", in.Len())
	}
}

// TestReadPINLineUntil_WipesPartialOnCancel: the reader goroutine left
// in Read when the context ends stops at its next byte and returns no
// PIN, so the partial PIN does not outlive the cancel.
func TestReadPINLineUntil_WipesPartialOnCancel(t *testing.T) {
	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		pin []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		pin, err := readPINLineUntil(ctx, pr, &pinInput{flag: "so-pin", label: "SO PIN"})
		done <- result{pin, err}
	}()
	if _, err := io.WriteString(pw, "12"); err != nil {
		t.Fatal(err)
	}
	cancel()
	_ = pw.Close()
	r := <-done
	if !errors.Is(r.err, context.Canceled) || r.pin != nil {
		t.Fatalf("got %q, %v; want no PIN and context.Canceled", r.pin, r.err)
	}
}

func TestCheckPINStdin_AtMostOne(t *testing.T) {
	so := &pinInput{flag: "so-pin", stdin: true}
	user := &pinInput{flag: "user-pin", stdin: true}
	var ia *InvalidArgError
	if err := checkPINStdin(so, user); !errors.As(err, &ia) || ia.Arg != "--user-pin-stdin" {
		t.Fatalf("want InvalidArgError on --user-pin-stdin, got %v", err)
	}
	user.stdin, user.file = false, "x"
	if err := checkPINStdin(so, user); err != nil {
		t.Fatalf("one stdin PIN: %v", err)
	}
}

func TestReadPIN_NoSourceNoTerminal(t *testing.T) {
	p := &pinInput{flag: "so-pin", label: "SO PIN"}
	_, err := readPIN(pinTestCmd(strings.NewReader("never-read\n")), p, pinRequired)
	var me *PINSourceMissingError
	if !errors.As(err, &me) || me.Flag != "so-pin" {
		t.Fatalf("want PINSourceMissingError, got %v", err)
	}
	if !strings.Contains(err.Error(), "--so-pin-file") || !strings.Contains(err.Error(), "--so-pin-stdin") {
		t.Fatalf("error does not name the sources: %v", err)
	}
	pin, err := readPIN(pinTestCmd(strings.NewReader("")), p, pinOptional)
	if err != nil || pin != nil {
		t.Fatalf("optional, no source: got %q, %v", pin, err)
	}
}

// fakeTerminal stands in a terminal for the duration of the test.
func fakeTerminal(t *testing.T, answer string) *int {
	t.Helper()
	calls := new(int)
	oldFD, oldRead := pinTerminalFD, pinReadPassword
	pinTerminalFD = func(io.Reader) (int, bool) { return 7, true }
	pinReadPassword = func(_ context.Context, fd int) ([]byte, error) {
		*calls++
		if fd != 7 {
			t.Errorf("ReadPassword fd %d, want 7", fd)
		}
		return []byte(answer), nil
	}
	t.Cleanup(func() { pinTerminalFD, pinReadPassword = oldFD, oldRead })
	return calls
}

func TestReadPIN_TerminalPrompt(t *testing.T) {
	calls := fakeTerminal(t, "4321")
	var prompt bytes.Buffer
	cmd := pinTestCmd(strings.NewReader(""))
	cmd.SetErr(&prompt)
	p := &pinInput{flag: "so-pin", label: "SO PIN"}
	pin, err := readPIN(cmd, p, pinRequired)
	if err != nil || string(pin) != "4321" || *calls != 1 {
		t.Fatalf("got %q, %v, %d calls", pin, err, *calls)
	}
	if !strings.Contains(prompt.String(), "SO PIN") || strings.Contains(prompt.String(), "4321") {
		t.Fatalf("prompt %q", prompt.String())
	}
	// An explicit source never prompts.
	p.file = testPINFile(t, "1111")
	if pin, err := readPIN(cmd, p, pinRequired); err != nil || string(pin) != "1111" || *calls != 1 {
		t.Fatalf("file over terminal: %q, %v, %d calls", pin, err, *calls)
	}
}

func TestReadPIN_TerminalEmptyAnswer(t *testing.T) {
	fakeTerminal(t, "")
	p := &pinInput{flag: "so-pin", label: "SO PIN"}
	if pin, err := readPIN(pinTestCmd(nil), p, pinOptional); err != nil || pin != nil {
		t.Fatalf("optional empty: %q, %v", pin, err)
	}
	var pe *PINInputError
	if _, err := readPIN(pinTestCmd(nil), p, pinRequired); !errors.As(err, &pe) {
		t.Fatalf("required empty: want PINInputError, got %v", err)
	}
}

// TestReadPIN_TerminalCanceled: canceling the command context (what
// SIGINT/SIGTERM do through signal.NotifyContext in main) ends a
// prompt that is waiting for input with a PINInputError that matches
// context.Canceled.
func TestReadPIN_TerminalCanceled(t *testing.T) {
	oldFD, oldRead := pinTerminalFD, pinReadPassword
	pinTerminalFD = func(io.Reader) (int, bool) { return 7, true }
	waiting := make(chan struct{})
	pinReadPassword = func(ctx context.Context, _ int) ([]byte, error) {
		close(waiting)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	t.Cleanup(func() { pinTerminalFD, pinReadPassword = oldFD, oldRead })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := pinTestCmd(nil)
	cmd.SetContext(ctx)
	type result struct {
		pin []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		pin, err := readPIN(cmd, &pinInput{flag: "pin", label: "PIN"}, pinRequired)
		done <- result{pin, err}
	}()
	<-waiting
	cancel()
	r := <-done
	var pe *PINInputError
	if !errors.As(r.err, &pe) || !errors.Is(r.err, context.Canceled) {
		t.Fatalf("want PINInputError wrapping context.Canceled, got %v", r.err)
	}
	if pe.Reason != "canceled" || r.pin != nil {
		t.Fatalf("reason %q, pin %q", pe.Reason, r.pin)
	}
}

func TestReadPIN_SecretHoldsOnlyThePIN(t *testing.T) {
	// The returned Secret aliases the read buffer with its capacity cut
	// to the PIN, so no newline or spare buffer survives past it, and
	// Wipe clears the bytes in place.
	p := &pinInput{flag: "so-pin", label: "SO PIN", file: writeModeFile(t, "wxyz\r\n", 0o600)}
	fromFile, err := readPINFile(p)
	if err != nil {
		t.Fatal(err)
	}
	fromStdin, err := readPINLine(context.Background(), strings.NewReader("abcd\r\n"), p)
	if err != nil {
		t.Fatal(err)
	}
	for name, pin := range map[string][]byte{"file": fromFile, "stdin": fromStdin} {
		if len(pin) != 4 || cap(pin) != len(pin) {
			t.Fatalf("%s: len %d cap %d", name, len(pin), cap(pin))
		}
	}
	fromFile.Wipe()
	fromStdin.Wipe()
	if !bytes.Equal(fromFile, make([]byte, 4)) || !bytes.Equal(fromStdin, make([]byte, 4)) {
		t.Fatalf("Wipe left %q / %q", fromFile, fromStdin)
	}
}

func TestReadPINPair_DualControl(t *testing.T) {
	so := func() *pinInput { return &pinInput{flag: "so-pin", label: "SO PIN"} }
	user := func() *pinInput { return &pinInput{flag: "user-pin", label: "User PIN"} }
	cmd := pinTestCmd(strings.NewReader(""))

	s, u := so(), user()
	s.file = testPINFile(t, "1234")
	var ia *InvalidArgError
	if _, _, err := readPINPair(cmd, s, u, "passphrase", "init"); !errors.As(err, &ia) || ia.Arg != "--so-pin-file" {
		t.Fatalf("SO PIN without user PIN source: %v", err)
	}
	s, u = so(), user()
	u.stdin = true
	if _, _, err := readPINPair(cmd, s, u, "passphrase", "init"); !errors.As(err, &ia) || ia.Arg != "--user-pin-stdin" {
		t.Fatalf("user PIN without SO PIN source: %v", err)
	}
	s, u = so(), user()
	s.file = testPINFile(t, "1234")
	u.file = testPINFile(t, "5678")
	var pna *PINsNotAllowedError
	if _, _, err := readPINPair(cmd, s, u, "none", "init"); !errors.As(err, &pna) {
		t.Fatalf("strategy none: want PINsNotAllowedError, got %v", err)
	}
	sp, up, err := readPINPair(cmd, s, u, "passphrase", "init")
	if err != nil || string(sp) != "1234" || string(up) != "5678" {
		t.Fatalf("pair: %q %q %v", sp, up, err)
	}
	// No sources, no terminal: no PINs at all.
	if sp, up, err := readPINPair(cmd, so(), user(), "passphrase", "init"); err != nil || sp != nil || up != nil {
		t.Fatalf("no sources: %q %q %v", sp, up, err)
	}
}

func TestReadPINPair_PromptOneEmptyRefused(t *testing.T) {
	answers := [][]byte{[]byte("1234"), nil}
	oldFD, oldRead := pinTerminalFD, pinReadPassword
	pinTerminalFD = func(io.Reader) (int, bool) { return 3, true }
	var got []byte
	pinReadPassword = func(context.Context, int) ([]byte, error) {
		a := answers[0]
		answers = answers[1:]
		if a != nil {
			got = a
		}
		return a, nil
	}
	t.Cleanup(func() { pinTerminalFD, pinReadPassword = oldFD, oldRead })
	so := &pinInput{flag: "so-pin", label: "SO PIN"}
	user := &pinInput{flag: "user-pin", label: "User PIN"}
	_, _, err := readPINPair(pinTestCmd(nil), so, user, "passphrase", "init")
	var ia *InvalidArgError
	if !errors.As(err, &ia) {
		t.Fatalf("SO PIN without user PIN at the prompt: %v", err)
	}
	if !bytes.Equal(got, make([]byte, 4)) {
		t.Fatalf("refused SO PIN not wiped: %q", got)
	}
}

func TestBarrierSeal_StdinPINNeedsAssumeYes(t *testing.T) {
	cmd := newBarrierSealCmd()
	cmd.SetIn(strings.NewReader("1234\n"))
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--so-pin-stdin"})
	err := cmd.Execute()
	var ia *InvalidArgError
	if !errors.As(err, &ia) || ia.Arg != "--so-pin-stdin" {
		t.Fatalf("want InvalidArgError on --so-pin-stdin, got %v", err)
	}
}

// TestBarrierSeal_StdinPINCanceled: `barrier seal --so-pin-stdin -y`
// waiting on an unterminated PIN line ends when the command context is
// canceled (as SIGINT/SIGTERM do in main), before any client call.
func TestBarrierSeal_StdinPINCanceled(t *testing.T) {
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close() }()
	cmd := newBarrierSealCmd()
	cmd.SetIn(pr)
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--so-pin-stdin", "-y"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- cmd.ExecuteContext(ctx) }()
	if _, err := io.WriteString(pw, "12"); err != nil {
		t.Fatal(err)
	}
	cancel()
	err := <-done
	var pe *PINInputError
	if !errors.As(err, &pe) || !errors.Is(err, context.Canceled) {
		t.Fatalf("want PINInputError wrapping context.Canceled, got %v", err)
	}
	if strings.Contains(err.Error(), "12") {
		t.Fatalf("error leaks the partial PIN: %v", err)
	}
}
