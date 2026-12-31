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

//go:build etcdconformance

package cluster

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// nodeLog is what the stand-in docker prints for every node: each way a log
// line can carry a credential, and two lines that carry none.
const nodeLog = `{"msg":"json","token":"leak-json","n":1}
{"msg":"words","password":"leak-first leak-second","n":2}
{"msg":"quote","client_secret":"leak-a\"leak-b","n":3}
{"msg":"key","api_key":"leak-api","n":4}
{"msg":"nested {\"access_token\":\"leak-nested leak-more\"}","n":5}
Authorization: Bearer leak-bearer
level=info pin=leak-logfmt n=6
started with 0123456789abcdef
-----BEGIN CERTIFICATE-----
leak-pem
-----END CERTIFICATE-----
{"msg":"node ready","key":"kept-key"}
kept-line
`

// runLogs runs the script's logs command on dir with a docker that prints
// log, and returns node 1's saved log, "" when the script deleted it.
func runLogs(t *testing.T, dir, log string) string {
	t.Helper()
	script, err := filepath.Abs("../../../scripts/etcd-conformance.sh")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "node.log"), []byte(log), 0o600); err != nil {
		t.Fatal(err)
	}
	docker := "#!/bin/sh\nexec cat '" + filepath.Join(bin, "node.log") + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(docker), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), script, "logs", dir)
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("logs: %v\n%s", err, out)
	}
	got, err := os.ReadFile(filepath.Join(dir, "logs", "node-1.log"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return string(got)
}

// TestLogs_HoldNoCredential pins that the node logs CI uploads carry no
// credential, key, token or PIN, and still carry the rest.
func TestLogs_HoldNoCredential(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "so.pin"), []byte("0123456789abcdef"), 0o600); err != nil {
		t.Fatal(err)
	}
	got := runLogs(t, dir, nodeLog)
	for _, secret := range []string{"leak", "0123456789abcdef", "BEGIN"} {
		if strings.Contains(got, secret) {
			t.Errorf("the saved log holds %q:\n%s", secret, got)
		}
	}
	for _, kept := range []string{`"key":"kept-key"`, "kept-line", `"n":2`, `"n":4`, "[redacted PEM]"} {
		if !strings.Contains(got, kept) {
			t.Errorf("the saved log lost %q:\n%s", kept, got)
		}
	}
}

// TestLogs_DeletesALogNamingAPrivateKey pins that a log the redaction could
// not clean is not kept.
func TestLogs_DeletesALogNamingAPrivateKey(t *testing.T) {
	if got := runLogs(t, t.TempDir(), "parsed a private key of the node\n"); got != "" {
		t.Errorf("kept a log that names a private key:\n%s", got)
	}
}
