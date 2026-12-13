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

package main

// PIN input for the qrdb CLI (#1808).
//
// A PIN never travels in argv: argv is visible to every local user
// through ps and /proc/<pid>/cmdline and lands in shell history. Each
// PIN a command takes has exactly three sources:
//
//   - the default: a no-echo prompt on stderr, only when stdin is a
//     terminal; SIGINT/SIGTERM abort it and restore the echo;
//   - --<pin>-file PATH: a regular file owned by the caller with no
//     group or other permission bits (mode&0o077 == 0); one trailing
//     newline ("\n" or "\r\n") is stripped;
//   - --<pin>-stdin: one line read from stdin. At most one PIN per
//     command may use stdin.
//
// With no source and no terminal a required PIN fails with
// PINSourceMissingError; the CLI never blocks on a prompt. The bytes
// go straight into a transport.Secret, never through a Go string;
// the read buffers are wiped and the caller wipes the Secret after
// the call.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// maxPINBytes bounds a PIN read from a file or stdin. PKCS#11 and TPM
// PINs are far shorter; the bound keeps a mistaken path (a log, a
// device) from being slurped into memory.
const maxPINBytes = 1024

// pinNeed says whether a command must have the PIN.
type pinNeed int

const (
	// pinOptional: an explicit source is read; with no source the
	// terminal prompt accepts an empty answer as "no PIN" and a
	// non-terminal stdin means "no PIN".
	pinOptional pinNeed = iota
	// pinRequired: the PIN must come from a source or the prompt;
	// no source and no terminal is PINSourceMissingError.
	pinRequired
)

// pinInput is the source a command was given for one PIN.
type pinInput struct {
	flag  string  // flag stem, e.g. "so-pin"
	label PINName // human name, e.g. "SO PIN"; never PIN bytes
	file  string  // --<flag>-file PATH
	stdin bool    // --<flag>-stdin
}

// bindPINInput registers --<flag>-file and --<flag>-stdin on cmd for
// p. The two are mutually exclusive.
func bindPINInput(cmd *cobra.Command, p *pinInput, flag string, label PINName) {
	p.flag, p.label = flag, label
	cmd.Flags().StringVar(&p.file, flag+"-file", "",
		"read the "+string(label)+" from PATH (a regular file owned by you, mode 0600 or stricter; one trailing newline is stripped)")
	cmd.Flags().BoolVar(&p.stdin, flag+"-stdin", false,
		"read the "+string(label)+" as one line from stdin")
	cmd.MarkFlagsMutuallyExclusive(flag+"-file", flag+"-stdin")
}

// explicit reports whether a file or stdin source was given.
func (p *pinInput) explicit() bool { return p.file != "" || p.stdin }

// sourceFlag names the flag that carried the explicit source, or the
// file flag when none was given.
func (p *pinInput) sourceFlag() string {
	if p.stdin {
		return "--" + p.flag + "-stdin"
	}
	return "--" + p.flag + "-file"
}

// checkPINStdin refuses more than one PIN on stdin: the first reader
// would consume the line meant for the second.
func checkPINStdin(inputs ...*pinInput) error {
	var first *pinInput
	for _, p := range inputs {
		if p == nil || !p.stdin {
			continue
		}
		if first != nil {
			return &InvalidArgError{
				Arg:    "--" + p.flag + "-stdin",
				Reason: "at most one PIN per command may come from stdin; --" + first.flag + "-stdin is already given",
			}
		}
		first = p
	}
	return nil
}

// pinTerminalFD reports the file descriptor of r when r is a terminal.
// A package variable so tests can stand in a fake terminal.
var pinTerminalFD = func(r io.Reader) (int, bool) {
	f, ok := r.(*os.File)
	if !ok || f == nil {
		return 0, false
	}
	fd := int(f.Fd())
	return fd, term.IsTerminal(fd)
}

// pinReadPassword reads a line from the terminal without echo. It
// returns ctx.Err() as soon as ctx is done (SIGINT/SIGTERM cancel the
// root context) and restores the terminal state on every path.
// A package variable so tests can stand in a fake terminal.
var pinReadPassword = readPasswordContext

// readPIN reads the PIN p from its source. A nil Secret with a nil
// error means "no PIN" and only happens for pinOptional.
func readPIN(cmd *cobra.Command, p *pinInput, need pinNeed) (transport.Secret, error) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	switch {
	case p.file != "":
		pin, err := readPINFile(p)
		if err != nil {
			return nil, err
		}
		return nonEmptyPIN(pin, p, p.file)
	case p.stdin:
		pin, err := readPINLine(ctx, cmd.InOrStdin(), p)
		if err != nil {
			return nil, err
		}
		return nonEmptyPIN(pin, p, "stdin")
	}
	fd, ok := pinTerminalFD(cmd.InOrStdin())
	if !ok {
		if need == pinRequired {
			return nil, &PINSourceMissingError{Which: p.label, Flag: p.flag}
		}
		return nil, nil
	}
	prompt := string(p.label)
	if need == pinOptional {
		prompt += " (empty for none)"
	}
	errOut := cmd.ErrOrStderr()
	_, _ = fmt.Fprint(errOut, prompt+": ")
	b, err := pinReadPassword(ctx, fd)
	_, _ = fmt.Fprintln(errOut)
	if err != nil {
		clear(b)
		if cerr := ctx.Err(); cerr != nil {
			return nil, &PINInputError{Which: p.label, Source: "terminal", Reason: "canceled", Err: cerr}
		}
		return nil, &PINInputError{Which: p.label, Source: "terminal", Reason: err.Error()}
	}
	if len(b) > maxPINBytes {
		clear(b)
		return nil, &PINInputError{Which: p.label, Source: "terminal", Reason: fmt.Sprintf("longer than %d bytes", maxPINBytes)}
	}
	if len(b) == 0 {
		if need == pinRequired {
			return nil, &PINInputError{Which: p.label, Source: "terminal", Reason: "empty"}
		}
		return nil, nil
	}
	return transport.Secret(b), nil
}

// withSOPINInput reads the optional SO PIN p and binds it to the
// command context with transport.WithSOPIN, which keeps its own copy;
// the read bytes are wiped before return. No PIN binds nothing.
func withSOPINInput(cmd *cobra.Command, p *pinInput) (context.Context, func(), error) {
	pin, err := readPIN(cmd, p, pinOptional)
	if err != nil {
		return nil, nil, err
	}
	defer pin.Wipe()
	return transport.WithSOPIN(cmd.Context(), pin)
}

// nonEmptyPIN refuses an empty PIN from an explicit source: naming a
// source and giving nothing is a mistake, not "no PIN".
func nonEmptyPIN(pin transport.Secret, p *pinInput, source string) (transport.Secret, error) {
	if len(pin) == 0 {
		return nil, &PINInputError{Which: p.label, Source: source, Reason: "empty"}
	}
	return pin, nil
}

// readPINLine reads one line from r one byte at a time, so nothing
// past the newline is consumed. A trailing "\r" is stripped. It returns
// a PINInputError wrapping ctx.Err() as soon as ctx is done (SIGINT or
// SIGTERM through the command context), with any partial PIN wiped.
// pinReadResult carries readPINLine's reader result across its channel.
// fmt never calls a method of an unexported field, so the Secret's own
// redaction does not apply to pin when the struct is printed: the struct
// redacts it itself, under every verb.
type pinReadResult struct {
	pin transport.Secret
	err error
}

// String prints the result with the PIN redacted.
func (r pinReadResult) String() string {
	return fmt.Sprintf("{pin:%v err:%v}", r.pin, r.err)
}

// Format writes String for every verb, so %v, %+v, %#v, %s, %x and the
// rest never print the PIN's bytes.
func (r pinReadResult) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, r.String())
}


func readPINLine(ctx context.Context, r io.Reader, p *pinInput) (transport.Secret, error) {
	canceled := func(err error) error {
		return &PINInputError{Which: p.label, Source: "stdin", Reason: "canceled", Err: err}
	}
	if err := ctx.Err(); err != nil {
		return nil, canceled(err)
	}
	ch := make(chan pinReadResult, 1)
	go func() {
		pin, err := readPINLineUntil(ctx, r, p)
		ch <- pinReadResult{pin, err}
	}()
	select {
	case res := <-ch:
		if err := ctx.Err(); err != nil {
			res.pin.Wipe()
			return nil, canceled(err)
		}
		return res.pin, res.err
	case <-ctx.Done():
		// The reader goroutine stays in Read until input or EOF arrives;
		// it then sees ctx done and wipes its buffer. Wipe anything it
		// returned in the meantime too.
		go func() { (<-ch).pin.Wipe() }()
		return nil, canceled(ctx.Err())
	}
}

// readPINLineUntil is readPINLine's reader: it stops, wiping the
// partial PIN, at the first byte read after ctx is done.
func readPINLineUntil(ctx context.Context, r io.Reader, p *pinInput) (transport.Secret, error) {
	buf := make([]byte, maxPINBytes)
	var one [1]byte
	defer clear(one[:])
	n := 0
	for {
		k, err := r.Read(one[:])
		if cerr := ctx.Err(); cerr != nil {
			clear(buf)
			return nil, cerr
		}
		if k == 1 {
			if one[0] == '\n' {
				break
			}
			if n == len(buf) {
				clear(buf)
				return nil, &PINInputError{Which: p.label, Source: "stdin", Reason: fmt.Sprintf("longer than %d bytes", maxPINBytes)}
			}
			buf[n] = one[0]
			n++
			continue
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			clear(buf)
			return nil, &PINInputError{Which: p.label, Source: "stdin", Reason: err.Error()}
		}
	}
	n = len(bytes.TrimSuffix(buf[:n], []byte{'\r'}))
	clear(buf[n:])
	return transport.Secret(buf[:n:n]), nil
}

// readPINFile reads the PIN file p.file. It refuses anything but a
// regular file owned by the caller with mode&0o077 == 0, opened
// without following a symlink, and strips one trailing newline.
func readPINFile(p *pinInput) (transport.Secret, error) {
	fail := func(reason string) error {
		return &PINInputError{Which: p.label, Source: p.file, Reason: reason}
	}
	f, err := openPINFile(p.file)
	if err != nil {
		return nil, fail(err.Error())
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return nil, fail(err.Error())
	}
	if !fi.Mode().IsRegular() {
		return nil, fail("not a regular file")
	}
	if err := checkPINFileAccess(f, fi); err != nil {
		return nil, fail(err.Error())
	}
	// Room for the PIN, "\r\n" and one byte to detect an oversize file.
	buf := make([]byte, maxPINBytes+3)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		clear(buf)
		return nil, fail(err.Error())
	}
	if line, ok := bytes.CutSuffix(buf[:n], []byte{'\n'}); ok {
		n = len(bytes.TrimSuffix(line, []byte{'\r'}))
	}
	if n > maxPINBytes {
		clear(buf)
		return nil, fail(fmt.Sprintf("longer than %d bytes", maxPINBytes))
	}
	clear(buf[n:])
	return transport.Secret(buf[:n:n]), nil
}

// readPINPair reads the SO PIN and user PIN of a barrier strategy
// under the dual-control rules (FIPS 140-3 / PCI-DSS v4):
//
//   - strategy=none refuses any PIN source and reads nothing;
//   - an explicit source for one PIN requires an explicit source for
//     the other;
//   - after the read, an SO PIN without a user PIN (or the reverse)
//     is refused and both are wiped.
//
// Both Secrets are nil when the command runs without PINs.
func readPINPair(cmd *cobra.Command, so, user *pinInput, strategy, op string) (transport.Secret, transport.Secret, error) {
	if strategy == "none" {
		if so.explicit() || user.explicit() {
			return nil, nil, &PINsNotAllowedError{Strategy: strategy, Op: op}
		}
		return nil, nil, nil
	}
	if err := checkPINPairSources(so, user); err != nil {
		return nil, nil, err
	}
	if err := checkPINStdin(so, user); err != nil {
		return nil, nil, err
	}
	soPin, err := readPIN(cmd, so, pinOptional)
	if err != nil {
		return nil, nil, err
	}
	userPin, err := readPIN(cmd, user, pinOptional)
	if err != nil {
		soPin.Wipe()
		return nil, nil, err
	}
	if (len(soPin) == 0) != (len(userPin) == 0) {
		soPin.Wipe()
		userPin.Wipe()
		if len(soPin) == 0 {
			return nil, nil, &InvalidArgError{Arg: "--" + user.flag + "-file", Reason: "a user PIN requires an SO PIN"}
		}
		return nil, nil, &InvalidArgError{Arg: "--" + so.flag + "-file", Reason: "an SO PIN requires a user PIN (FIPS 140-3 / PCI-DSS v4 dual-control)"}
	}
	return soPin, userPin, nil
}

// checkPINPairSources refuses an explicit source on one PIN of a
// dual-control pair without one on the other.
func checkPINPairSources(so, user *pinInput) error {
	switch {
	case so.explicit() && !user.explicit():
		return &InvalidArgError{
			Arg:    so.sourceFlag(),
			Reason: "requires --" + user.flag + "-file or --" + user.flag + "-stdin (FIPS 140-3 / PCI-DSS v4 dual-control)",
		}
	case user.explicit() && !so.explicit():
		return &InvalidArgError{
			Arg:    user.sourceFlag(),
			Reason: "requires --" + so.flag + "-file or --" + so.flag + "-stdin",
		}
	}
	return nil
}
