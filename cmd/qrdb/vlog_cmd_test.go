//go:build qrdb_vlog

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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// vlogCLI runs qrdb vlog verbs against one embedded client over a real,
// in-memory log service, so a sequence of verbs sees one log's state.
type vlogCLI struct {
	t *testing.T
}

// newVlogCLI connects the package client to an embedded transport serving
// servicetest's log service and restores the package globals on cleanup.
func newVlogCLI(t *testing.T) *vlogCLI {
	t.Helper()

	oldClient, oldWriter, oldFormat := client, outputWriter, outputFormat
	t.Cleanup(func() { client, outputWriter, outputFormat = oldClient, oldWriter, oldFormat })
	client = vlogClientOver(t, servicetest.NewLogService(t))
	return &vlogCLI{t: t}
}

// vlogClientOver returns a client connected to an embedded transport over logs.
func vlogClientOver(t *testing.T, logs service.LogService) *sdk.Client {
	t.Helper()
	tr, err := embedded.New(newMockKVService(), newMockAdminService(), embedded.WithLogService(logs))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	return cl
}

// run executes one qrdb vlog invocation in the given output format and
// returns what it printed.
func (c *vlogCLI) run(format string, args ...string) (string, error) {
	c.t.Helper()
	var buf bytes.Buffer
	outputWriter = &buf
	outputFormat = format

	cmd := newVlogCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs(args)
	err := cmd.ExecuteContext(context.Background())
	return buf.String(), err
}

// must runs a verb in table format and fails the test on an error.
func (c *vlogCLI) must(args ...string) string {
	c.t.Helper()
	out, err := c.run("table", args...)
	if err != nil {
		c.t.Fatalf("qrdb vlog %s: %v", strings.Join(args, " "), err)
	}
	return out
}

// seed creates a signed log named ledger holding the given entries.
func (c *vlogCLI) seed(entries ...string) {
	c.t.Helper()
	c.must("create", "--log", "ledger", "--origin", servicetest.LogOrigin, "--signing-key-type", "ed25519", "--allow-expire-bodies")
	if len(entries) == 0 {
		return
	}
	args := []string{"append", "--log", "ledger"}
	for _, e := range entries {
		args = append(args, "--entry", e)
	}
	c.must(args...)
}

func requireContains(t *testing.T, out string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Fatalf("output %q does not contain %q", out, w)
		}
	}
}

func TestParseVlogSigningKeyType_AcceptsEveryKnownType(t *testing.T) {
	for name, want := range vlogSigningKeyTypes {
		got, err := parseVlogSigningKeyType(name, false)
		if err != nil || got != want {
			t.Fatalf("parseVlogSigningKeyType(%q) = %q, %v; want %q", name, got, err, want)
		}
	}
	got, err := parseVlogSigningKeyType("", true)
	if err != nil || got != "" {
		t.Fatalf("optional empty = %q, %v; want empty, nil", got, err)
	}
}

func TestParseVlogSigningKeyType_RejectsUnknownAndRequiredEmpty(t *testing.T) {
	for _, name := range []string{"rsa", ""} {
		_, err := parseVlogSigningKeyType(name, false)
		var ife *InvalidFlagValueError
		if !errors.As(err, &ife) || ife.Flag != "signing-key-type" {
			t.Fatalf("parseVlogSigningKeyType(%q) error = %v; want *InvalidFlagValueError", name, err)
		}
	}
}

func TestPrintVlogResult_TableRunsTheTextPrinter(t *testing.T) {
	var buf bytes.Buffer
	oldWriter, oldFormat := outputWriter, outputFormat
	t.Cleanup(func() { outputWriter, outputFormat = oldWriter, oldFormat })
	outputWriter, outputFormat = &buf, "table"

	called := false
	if err := printVlogResult(struct{}{}, func() { called = true }); err != nil || !called {
		t.Fatalf("printVlogResult table: called=%v err=%v", called, err)
	}
}

func TestPrintVlogResult_StructuredFormatsSkipTheTextPrinter(t *testing.T) {
	oldWriter, oldFormat := outputWriter, outputFormat
	t.Cleanup(func() { outputWriter, outputFormat = oldWriter, oldFormat })
	for format, want := range map[string]string{"json": `"expired": 3`, "yaml": "expired: 3"} {
		var buf bytes.Buffer
		outputWriter, outputFormat = &buf, format
		err := printVlogResult(&vlogwire.ExpireResult{Expired: 3}, func() { t.Fatalf("%s ran the text printer", format) })
		if err != nil {
			t.Fatalf("printVlogResult %s: %v", format, err)
		}
		requireContains(t, buf.String(), want)
	}
}

func TestPrintVlogKey_PrintsVersionAndHexKey(t *testing.T) {
	var buf bytes.Buffer
	oldWriter := outputWriter
	t.Cleanup(func() { outputWriter = oldWriter })
	outputWriter = &buf

	printVlogKey(&vlogwire.HeadKey{Version: 2, PublicKey: []byte{0xab, 0xcd}})
	requireContains(t, buf.String(), "Key version: 2", "Public key:  abcd")
}

func TestPrintVlogKey_NilPrintsNothing(t *testing.T) {
	var buf bytes.Buffer
	oldWriter := outputWriter
	t.Cleanup(func() { outputWriter = oldWriter })
	outputWriter = &buf

	printVlogKey(nil)
	if buf.Len() != 0 {
		t.Fatalf("printVlogKey(nil) printed %q", buf.String())
	}
}

func TestPrintVlogHashes_OneHexLinePerHash(t *testing.T) {
	var buf bytes.Buffer
	oldWriter := outputWriter
	t.Cleanup(func() { outputWriter = oldWriter })
	outputWriter = &buf

	printVlogHashes([][]byte{{0x01}, {0xff, 0x00}})
	if got := buf.String(); got != "01\nff00\n" {
		t.Fatalf("printVlogHashes = %q", got)
	}
}

func TestPrintVlogHashes_EmptyPrintsNothing(t *testing.T) {
	var buf bytes.Buffer
	oldWriter := outputWriter
	t.Cleanup(func() { outputWriter = oldWriter })
	outputWriter = &buf

	printVlogHashes(nil)
	if buf.Len() != 0 {
		t.Fatalf("printVlogHashes(nil) printed %q", buf.String())
	}
}

func TestNewVlogCmd_RegistersTheVerbs(t *testing.T) {
	cmd := newVlogCmd()
	want := []string{"add-cosignatures", "append", "cosign", "create", "expire", "get", "head", "list", "prove-consistency", "prove-inclusion", "rotate-key", "sign-head", "watch"}
	var got []string
	for _, sub := range cmd.Commands() {
		got = append(got, sub.Name())
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("vlog verbs = %v; want %v", got, want)
	}
}

func TestNewVlogCmd_IsRegisteredOnTheRoot(t *testing.T) {
	sub, _, err := newRootCmd().Find([]string{"vlog", "head"})
	if err != nil || sub.Name() != "head" {
		t.Fatalf("root does not route vlog head: %v", err)
	}
}

func TestVlogCreate_PrintsLogDatabaseAndKey(t *testing.T) {
	cli := newVlogCLI(t)
	out := cli.must("create", "--log", "ledger", "--origin", servicetest.LogOrigin, "--signing-key-type", "ed25519")
	requireContains(t, out, "Log:         ledger", "Database:    system", "Key version: 1")
}

func TestVlogCreate_RejectsAnUnknownKeyTypeAndADuplicate(t *testing.T) {
	cli := newVlogCLI(t)
	if _, err := cli.run("table", "create", "--log", "ledger", "--signing-key-type", "rsa"); err == nil {
		t.Fatal("create with an unknown key type succeeded")
	}
	cli.must("create", "--log", "ledger", "--origin", servicetest.LogOrigin)
	_, err := cli.run("table", "create", "--log", "ledger", "--origin", servicetest.LogOrigin)
	if exists := (*vlog.LogExistsError)(nil); !errors.As(err, &exists) || exists.ID.Log != "ledger" {
		t.Fatalf("second create error = %v (%T); want *vlog.LogExistsError naming ledger", err, err)
	}
}

func TestVlogList_PrintsEveryLog(t *testing.T) {
	cli := newVlogCLI(t)
	cli.must("create", "--log", "ledger", "--origin", servicetest.LogOrigin)
	cli.must("create", "--log", "events", "--origin", servicetest.LogOrigin)
	requireContains(t, cli.must("list"), "ledger\n", "events\n")
}

func TestVlogList_JSONCarriesTheLogs(t *testing.T) {
	cli := newVlogCLI(t)
	cli.must("create", "--log", "ledger", "--origin", servicetest.LogOrigin)
	out, err := cli.run("json", "list")
	if err != nil {
		t.Fatalf("list json: %v", err)
	}
	var resp vlogwire.ListResult
	if err := json.Unmarshal([]byte(out), &resp); err != nil || len(resp.Logs) != 1 || resp.Logs[0] != "ledger" {
		t.Fatalf("list json = %q (%v)", out, err)
	}
}

func TestVlogAppend_PrintsFirstIndexAndCount(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a", "b")
	requireContains(t, cli.must("append", "--log", "ledger", "--entry", "c"), "First index: 2", "Count:       1")
}

func TestVlogAppend_MissingLogIsNotFound(t *testing.T) {
	cli := newVlogCLI(t)
	_, err := cli.run("table", "append", "--log", "absent", "--entry", "x")
	var nf *vlog.LogNotFoundError
	if !errors.As(err, &nf) || nf.ID.Log != "absent" {
		t.Fatalf("append to a missing log error = %v; want *vlog.LogNotFoundError", err)
	}
	if _, err := cli.run("table", "append", "--log", "absent"); err == nil {
		t.Fatal("append without --entry succeeded")
	}
}

func TestVlogGet_PrintsIndexedBodies(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a", "b", "c")
	out := cli.must("get", "--log", "ledger", "--from", "1", "--limit", "2")
	if out != "1\tb\n2\tc\n" {
		t.Fatalf("get = %q", out)
	}
}

func TestVlogGet_MarksExpiredEntries(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a", "b")
	cli.must("expire", "--log", "ledger", "--cutoff", "1")
	requireContains(t, cli.must("get", "--log", "ledger"), "0\t(expired)\n", "1\tb\n")
}

func TestVlogProveInclusion_PrintsTheAuditPath(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a", "b")
	out := cli.must("prove-inclusion", "--log", "ledger", "--index", "0", "--size", "2")
	requireContains(t, out, "Index: 0", "Size:  2")
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if _, err := hex.DecodeString(lines[len(lines)-1]); err != nil || len(lines) != 3 {
		t.Fatalf("prove-inclusion = %q; want two header lines and one hash", out)
	}
}

func TestVlogProveInclusion_IndexBeyondTheTreeFails(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a")
	if _, err := cli.run("table", "prove-inclusion", "--log", "ledger", "--index", "5", "--size", "1"); err == nil {
		t.Fatal("prove-inclusion of an index beyond the tree succeeded")
	}
}

func TestVlogProveConsistency_PrintsTheProof(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a", "b", "c")
	out := cli.must("prove-consistency", "--log", "ledger", "--size1", "1", "--size2", "3")
	requireContains(t, out, "Size1: 1", "Size2: 3")
}

func TestVlogProveConsistency_SizeBeyondTheTreeFails(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a")
	if _, err := cli.run("table", "prove-consistency", "--log", "ledger", "--size1", "1", "--size2", "9"); err == nil {
		t.Fatal("prove-consistency beyond the tree succeeded")
	}
}

func TestVlogHead_PrintsSizeRootAndCheckpoint(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a", "b")
	cli.must("sign-head", "--log", "ledger")
	out := cli.must("head", "--log", "ledger")
	requireContains(t, out, "Size:            2", "Checkpoint size: 2", servicetest.LogOrigin)
}

func TestVlogHead_MissingLogIsNotFound(t *testing.T) {
	cli := newVlogCLI(t)
	_, err := cli.run("table", "head", "--log", "absent")
	var nf *vlog.LogNotFoundError
	if !errors.As(err, &nf) {
		t.Fatalf("head of a missing log error = %v; want *vlog.LogNotFoundError", err)
	}
}

func TestVlogSignHead_PrintsTheCheckpoint(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a")
	out := cli.must("sign-head", "--log", "ledger")
	requireContains(t, out, servicetest.LogOrigin+"\n1\n", "— ")
}

func TestVlogSignHead_SecondSignAtTheSameSizeIsRefused(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a")
	cli.must("sign-head", "--log", "ledger")
	_, err := cli.run("table", "sign-head", "--log", "ledger")
	if exists := (*vlog.CheckpointExistsError)(nil); !errors.As(err, &exists) || exists.Size != 1 {
		t.Fatalf("second sign-head error = %v (%T); want *vlog.CheckpointExistsError at size 1", err, err)
	}
	cli.must("append", "--log", "ledger", "--entry", "b")
	cli.must("sign-head", "--log", "ledger")
}

// cosignerFlag is k as --cosigner takes it.
func cosignerFlag(k vlog.CosignerKey) string {
	return "name=" + k.Name + ",party=" + k.Party + ",type=" + string(k.Type) + ",key=" + base64.StdEncoding.EncodeToString(k.PublicKey)
}

// TestVlogAddCosignaturesCommand hands in a co-signer's line from a file and
// from stdin: the command and the head after it report the co-signer.
func TestVlogAddCosignaturesCommand(t *testing.T) {
	cli := newVlogCLI(t)
	w := servicetest.NewCosigner(t, "w1.example.com")
	out, err := cli.run("json", "create", "--log", "ledger", "--origin", servicetest.LogOrigin, "--signing-key-type", "ed25519",
		"--cosigner", cosignerFlag(w.Key), "--cosign-threshold", "1")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	var created vlogwire.CreateResult
	if err := json.Unmarshal([]byte(out), &created); err != nil || created.Key == nil {
		t.Fatalf("create printed %q: %v", out, err)
	}
	cli.must("append", "--log", "ledger", "--entry", "a")
	note := []byte(cli.must("sign-head", "--log", "ledger"))
	requireContains(t, cli.must("head", "--log", "ledger"), "Cosigned:        false (threshold 1)")
	requireContains(t, cli.must("head", "--log", "ledger", "--cosigned"), "Checkpoint size: 0", "Cosigned:        false (threshold 1)")

	cosigned := w.Cosign(t, servicetest.LogOrigin, vlog.HeadKey{Version: created.Key.Version, PublicKey: created.Key.PublicKey}, note)
	path := filepath.Join(t.TempDir(), "cosigned")
	if err := os.WriteFile(path, cosigned, 0o600); err != nil {
		t.Fatal(err)
	}
	report := []string{"Cosigned:        true (threshold 1)", "Cosigner:        w1.example.com at ", string(cosigned)}
	requireContains(t, cli.must("add-cosignatures", "--log", "ledger", "--checkpoint", path), report...)
	requireContains(t, cli.must("head", "--log", "ledger", "--cosigned"), report...)

	var buf bytes.Buffer
	outputWriter = &buf
	cmd := newVlogCmd()
	cmd.SetIn(bytes.NewReader(cosigned))
	cmd.SetArgs([]string{"add-cosignatures", "--log", "ledger", "--checkpoint", "-"})
	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("add-cosignatures from stdin: %v", err)
	}
	requireContains(t, buf.String(), report...)

	var unread *FileReadError
	if _, err := cli.run("table", "add-cosignatures", "--log", "ledger", "--checkpoint", path+".absent"); !errors.As(err, &unread) {
		t.Fatalf("absent file: err = %v (%T), want *FileReadError", err, err)
	}
	if _, err := cli.run("table", "add-cosignatures", "--log", "ledger", "--checkpoint", "-"); err == nil {
		t.Fatal("an empty checkpoint was accepted")
	}
}

// writeVlogFile writes content to a new file of mode and returns its path.
func writeVlogFile(t *testing.T, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
	return path
}

// newVlogWitness creates and signs the log ledger, which asks threshold of two
// co-signers. It returns the --cosigner values of the first, a witness over
// TLS that wants a token, and of the second, which is down.
func newVlogWitness(t *testing.T, cli *vlogCLI, threshold int) (up, down string) {
	t.Helper()
	w, absent := servicetest.NewCosigner(t, "w1.example.com"), servicetest.NewCosigner(t, "w2.example.com")
	out, err := cli.run("json", "create", "--log", "ledger", "--origin", servicetest.LogOrigin, "--signing-key-type", "ed25519",
		"--cosigner", cosignerFlag(w.Key), "--cosigner", cosignerFlag(absent.Key), "--cosign-threshold", strconv.Itoa(threshold))
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	var created vlogwire.CreateResult
	if err := json.Unmarshal([]byte(out), &created); err != nil || created.Key == nil {
		t.Fatalf("create printed %q: %v", out, err)
	}
	cli.must("append", "--log", "ledger", "--entry", "a")
	cli.must("sign-head", "--log", "ledger")

	server := httptest.NewTLSServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/vlog/add-checkpoint" || r.Header.Get("Authorization") != "Bearer secret" {
			http.Error(rw, "no", http.StatusUnauthorized)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		_, _, checkpoint, err := vlog.ParseAddCheckpoint(body)
		if err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		note := w.Cosign(t, servicetest.LogOrigin, vlog.HeadKey{Version: created.Key.Version, PublicKey: created.Key.PublicKey}, checkpoint)
		_, _ = rw.Write(bytes.TrimPrefix(note, checkpoint))
	}))
	t.Cleanup(server.Close)
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}))
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	return "url=" + server.URL + "/vlog,token-file=" + writeVlogFile(t, "secret\n", 0o600) + ",ca-file=" + writeVlogFile(t, ca, 0o600),
		"url=" + closed.URL + "/vlog"
}

// TestVlogCosignCommand: the command stores the lines of the co-signers that
// answer, prints the cause for one that does not, and fails only when the
// threshold is not met.
func TestVlogCosignCommand(t *testing.T) {
	t.Run("threshold met with one co-signer down", func(t *testing.T) {
		cli := newVlogCLI(t)
		up, down := newVlogWitness(t, cli, 1)
		out := cli.must("cosign", "--log", "ledger", "--cosigner", down, "--cosigner", up)
		requireContains(t, out, "Checkpoint size: 1", "/vlog stored w1.example.com\n", "/vlog failed: ", "Cosigned:        true (threshold 1)", "Cosigner:        w1.example.com at ")
		requireContains(t, cli.must("head", "--log", "ledger", "--cosigned"), "Checkpoint size: 1", "Cosigned:        true (threshold 1)")
	})

	t.Run("one short of the threshold", func(t *testing.T) {
		cli := newVlogCLI(t)
		up, down := newVlogWitness(t, cli, 2)
		for _, format := range []string{"table", "json", "yaml"} {
			out, err := cli.run(format, "cosign", "--log", "ledger", "--cosigner", up, "--cosigner", down)
			var short *VlogThresholdNotMetError
			if !errors.As(err, &short) || short.Log != "ledger" || short.Size != 1 || short.Threshold != 2 {
				t.Fatalf("%s: err = %v (%T), want *VlogThresholdNotMetError of ledger, size 1, threshold 2", format, err, err)
			}
			requireContains(t, short.Error(), `"ledger"`, "size 1", "threshold of 2")
			requireContains(t, out, "w1.example.com", "refused")
		}
		out, _ := cli.run("json", "cosign", "--log", "ledger", "--cosigner", up, "--cosigner", down)
		var got vlogCosignOutput
		if err := json.Unmarshal([]byte(out), &got); err != nil {
			t.Fatalf("cosign printed %q: %v", out, err)
		}
		if got.Log != "ledger" || got.Size != 1 || got.Report.Cosigned || len(got.Answers) != 2 ||
			got.Answers[0].Error != "" || strings.Join(got.Answers[0].Stored, ",") != "w1.example.com" ||
			got.Answers[1].Error == "" || len(got.Answers[1].Stored) != 0 {
			t.Fatalf("cosign = %+v, want the line of the first co-signer and the cause of the second", got)
		}
	})

	t.Run("a log with no checkpoint", func(t *testing.T) {
		cli := newVlogCLI(t)
		cli.seed()
		var none *sdk.VlogNoCheckpointError
		if _, err := cli.run("table", "cosign", "--log", "ledger", "--cosigner", "url=https://w.example.com"); !errors.As(err, &none) {
			t.Fatalf("err = %v (%T), want *sdk.VlogNoCheckpointError", err, err)
		}
	})
}

// TestVlogCosign_RefusesACosignerFlag: a value of another form is refused
// before any co-signer is asked, and no refusal quotes a token.
func TestVlogCosign_RefusesACosignerFlag(t *testing.T) {
	const url = "url=https://w.example.com/vlog"
	secret := writeVlogFile(t, "hunter2", 0o600)
	cli := newVlogCLI(t)
	refusal := func(t *testing.T, value string) error {
		t.Helper()
		_, err := cli.run("table", "cosign", "--log", "ledger", "--cosigner", value)
		if err == nil || strings.Contains(err.Error(), "hunter2") {
			t.Fatalf("--cosigner %q: err = %v, want a refusal without the token", value, err)
		}
		return err
	}
	for _, value := range []string{"", "https://w.example.com", "ca-file=ca.pem", "url=", url + "," + url, url + ",token=hunter2", url + ",token-file="} {
		var flag *InvalidFlagValueError
		if err := refusal(t, value); !errors.As(err, &flag) || flag.Flag != "cosigner" {
			t.Errorf("--cosigner %q: err = %v (%T), want *InvalidFlagValueError", value, err, err)
		}
	}
	for name, path := range map[string]string{
		"readable by others": writeVlogFile(t, "hunter2", 0o644),
		"empty":              writeVlogFile(t, " \n", 0o600),
		"too long":           writeVlogFile(t, strings.Repeat("a", maxVlogTokenBytes+1), 0o600),
		"a directory":        t.TempDir(),
		"absent":             secret + ".absent",
	} {
		var file *VlogTokenFileError
		if err := refusal(t, url+",token-file="+path); !errors.As(err, &file) || file.Path != path {
			t.Errorf("token file %s: err = %v (%T), want *VlogTokenFileError", name, err, err)
		}
	}
	var ca *transport.CAFileReadError
	if err := refusal(t, url+",ca-file="+secret+".absent"); !errors.As(err, &ca) {
		t.Errorf("absent CA file: err = %v (%T), want *transport.CAFileReadError", err, err)
	}
	var plain *sdk.HTTPCosignerURLError
	if err := refusal(t, "url=http://w.example.com/vlog,token-file="+secret); !errors.As(err, &plain) {
		t.Errorf("token without TLS: err = %v (%T), want *sdk.HTTPCosignerURLError", err, err)
	}
}

// TestVlogWatchCommands watches a log, reads the watch before and after the
// node cosigned for it, and ends it. The key a watch prints is the one the
// node cosigns with, in the form vlog create takes.
func TestVlogWatchCommands(t *testing.T) {
	cli := newVlogCLI(t)
	log := vlogtest.NewLog(t, "log.example.com/2026", "a", "b", "c")
	create := []string{"watch", "create", "--origin", log.Origin, "--log-key-name", vlogtest.LogKeyName,
		"--log-key", base64.StdEncoding.EncodeToString(log.PublicKey()),
		"--cosigner", "name=node.example.com/pq", "--cosigner", "name=node.example.com/ed,type=ed25519"}
	created := cli.must(create...)
	requireContains(t, created, "Origin:       log.example.com/2026\n", "Log key name: "+vlogtest.LogKeyName+"\n", "Last size:    none\n",
		"Cosigner:     name=node.example.com/pq,type=ml-dsa-44,key=", "Cosigner:     name=node.example.com/ed,type=ed25519,key=")
	if list := cli.must("watch", "list"); list != created {
		t.Fatalf("watch list = %q, want what create printed %q", list, created)
	}
	var exists *vlog.WatchExistsError
	if _, err := cli.run("table", create...); !errors.As(err, &exists) {
		t.Fatalf("a second watch of the log = %v (%T), want *vlog.WatchExistsError", err, err)
	}

	note := log.Checkpoint(t, 3)
	signed, err := client.Vlog().VlogCosign(context.Background(), &vlogwire.CosignRequest{Checkpoint: note})
	if err != nil {
		t.Fatalf("VlogCosign: %v", err)
	}
	requireContains(t, cli.must("watch", "list"), "Last size:    3\n")
	out, err := cli.run("json", "watch", "list")
	var list vlogwire.WatchListResult
	if err != nil || json.Unmarshal([]byte(out), &list) != nil || len(list.Watches) != 1 {
		t.Fatalf("watch list printed %q: %v", out, err)
	}
	vlogtest.VerifyCosigned(t, list.Watches[0], note, signed.Signatures)
	for _, c := range list.Watches[0].Cosigners {
		key, err := parseVlogCosigner("party=p,name=" + c.Name + ",type=" + string(c.Type) + ",key=" + base64.StdEncoding.EncodeToString(c.PublicKey))
		if err != nil || !bytes.Equal(key.PublicKey, c.PublicKey) {
			t.Fatalf("vlog create does not read the key of %s: %v", c.Name, err)
		}
	}

	requireContains(t, cli.must("watch", "delete", "--origin", log.Origin), "Deleted: log.example.com/2026\n")
	if list := cli.must("watch", "list"); list != "" {
		t.Fatalf("watch list after the delete = %q, want nothing", list)
	}
	var absent *vlog.WatchNotFoundError
	if _, err := cli.run("table", "watch", "delete", "--origin", log.Origin); !errors.As(err, &absent) {
		t.Fatalf("a second delete = %v (%T), want *vlog.WatchNotFoundError", err, err)
	}
}

// TestVlogWatchList_NamesAnUnreadableWatch prints the readable watch and the
// record that cannot be read, in every format, and then fails with its error.
func TestVlogWatchList_NamesAnUnreadableWatch(t *testing.T) {
	cli := newVlogCLI(t)
	client = vlogClientOver(t, unreadableWatches{})
	for _, format := range []string{"table", "json", "yaml"} {
		out, err := cli.run(format, "watch", "list")
		var unreadable *vlog.WatchRecordError
		if !errors.As(err, &unreadable) || unreadable.Record != "00ff" {
			t.Fatalf("%s: watch list = %v (%T), want *vlog.WatchRecordError of 00ff", format, err, err)
		}
		requireContains(t, out, "00ff", "log.example.com/2026")
	}
}

// unreadableWatches lists one readable watch and one record that is not.
type unreadableWatches struct{ service.LogService }

func (unreadableWatches) ListWatches(context.Context, *service.ListWatchesRequest) ([]vlog.Watch, error) {
	return []vlog.Watch{{Unreadable: &vlog.WatchRecordError{Record: "00ff", Reason: "why"}}, {Origin: "log.example.com/2026"}}, nil
}

// TestVlogWatchCreate_RefusesABadFlag names each value the command refuses
// before it asks the node.
func TestVlogWatchCreate_RefusesABadFlag(t *testing.T) {
	cli := newVlogCLI(t)
	for _, c := range []struct{ flag, logKey, cosigner string }{
		{"log-key", "!!", "name=n"},
		{"log-key", "", "name=n"},
		{"cosigner", "aGk=", ""},
		{"cosigner", "aGk=", "type=ed25519"},
		{"cosigner", "aGk=", "name=n,name=m"},
		{"cosigner", "aGk=", "name=n,key=aGk="},
	} {
		_, err := cli.run("table", "watch", "create", "--origin", "log.example.com", "--log-key-name", "k", "--log-key", c.logKey, "--cosigner", c.cosigner)
		var bad *InvalidFlagValueError
		if !errors.As(err, &bad) || bad.Flag != c.flag {
			t.Errorf("--log-key %q --cosigner %q: err = %v (%T), want *InvalidFlagValueError of %s", c.logKey, c.cosigner, err, err, c.flag)
		}
	}
}

// TestParseVlogCosigner_ReadsEveryField reads a key of each type, with the
// fields in two orders, as the SDK's key.
func TestParseVlogCosigner_ReadsEveryField(t *testing.T) {
	for value, want := range map[string]sdk.VlogCosignerKey{
		"name=w1.example.com,party=p1,type=ed25519,key=AQI=":   {Name: "w1.example.com", Party: "p1", Type: "ed25519", PublicKey: []byte{1, 2}},
		"key=AwQ=,type=ml-dsa-44,party=p2,name=w2.example.com": {Name: "w2.example.com", Party: "p2", Type: "ml-dsa-44", PublicKey: []byte{3, 4}},
	} {
		got, err := parseVlogCosigner(value)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("parseVlogCosigner(%q) = %+v, %v; want %+v", value, got, err, want)
		}
	}
}

func TestVlogCreate_RefusesABadCosigner(t *testing.T) {
	cli := newVlogCLI(t)
	for _, value := range []string{
		"", "w1", "name=w1,party=p,type=ed25519", "name=w1,party=p,type=ed25519,key=!!",
		"name=w1,name=w2,party=p,type=ed25519,key=aGk=", "name=w1,party=p,type=ed25519,key=aGk=,note=x",
	} {
		_, err := cli.run("table", "create", "--log", "l", "--origin", servicetest.LogOrigin, "--cosigner", value)
		var bad *InvalidFlagValueError
		if !errors.As(err, &bad) || bad.Flag != "cosigner" {
			t.Errorf("--cosigner %q: err = %v (%T), want *InvalidFlagValueError", value, err, err)
		}
	}
}

func TestVlogRotateKey_AdvancesTheKeyVersion(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed()
	requireContains(t, cli.must("rotate-key", "--log", "ledger", "--signing-key-type", "ecdsa-p256-sha256"), "Key version: 2")
}

func TestVlogRotateKey_RejectsAnUnknownKeyType(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed()
	if _, err := cli.run("table", "rotate-key", "--log", "ledger", "--signing-key-type", "rsa"); err == nil {
		t.Fatal("rotate-key with an unknown key type succeeded")
	}
}

func TestVlogExpire_PrintsTheExpiredCount(t *testing.T) {
	cli := newVlogCLI(t)
	cli.seed("a", "b", "c")
	requireContains(t, cli.must("expire", "--log", "ledger", "--cutoff", "2"), "Expired: 2")
}

func TestVlogExpire_RefusedWhenTheLogDoesNotAllowIt(t *testing.T) {
	cli := newVlogCLI(t)
	cli.must("create", "--log", "ledger", "--origin", servicetest.LogOrigin)
	cli.must("append", "--log", "ledger", "--entry", "a")
	_, err := cli.run("table", "expire", "--log", "ledger", "--cutoff", "1")
	if refused := (*vlog.ExpireNotAllowedError)(nil); !errors.As(err, &refused) || refused.ID.Log != "ledger" {
		t.Fatalf("expire on a log without --allow-expire-bodies error = %v (%T); want *vlog.ExpireNotAllowedError", err, err)
	}
}
