// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

//go:build integration

// login_no_bearer_cli_test.go pins the fail-closed login contract of #1803
// on every network transport (REST, gRPC, QUIC, MCP, Unix). No network
// transport offers the begin/finish login ceremony: `qrdb auth login` drives
// the LoginAuthFactor RPC, an authorized lookup that resolves a (type,
// lookup key) tuple to its user and carries no proof. Because it carries no
// proof it must never mint a credential: the response names the user and the
// factor and holds no bearer, token or session, for an mtls, fido2 or piv
// factor alike. Only the embedded LoginClient's FinishLogin, which verifies
// the proof (sdk/go/transport/embedded/login.go), issues a bearer.
package integration_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// credentialKeyFragments are the JSON key fragments a minted credential
// would travel under. A LoginAuthFactor response must carry none of them.
var credentialKeyFragments = []string{"bearer", "token", "session", "secret", "jwt"}

func TestAuthLogin_CLI_IssuesNoBearer_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			testAuthLoginIssuesNoBearerOverProtocol(t, node, proto)
		})
	}
}

func testAuthLoginIssuesNoBearerOverProtocol(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	out, err := runCLIProto(t, node, proto, "--output", "json", "users", "create", "--without-email-login-key",
		"--username", fmt.Sprintf("nb-%s-%d", proto.name, time.Now().UnixNano()))
	if err != nil {
		t.Fatalf("[%s] users create (fixture): %v\noutput: %s", proto.name, err, out)
	}
	var u userCLIJSON
	if jerr := json.Unmarshal([]byte(out), &u); jerr != nil {
		t.Fatalf("[%s] decode users create JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	userID := fmt.Sprintf("%d", u.ID)

	cert, _ := node.ca.generateAdminClientCert(t, t.TempDir())
	type loginCase struct {
		factorType string
		addArgs    []string
		loginArgs  []string
	}
	cases := []loginCase{
		{factorType: "mtls", addArgs: []string{"--cert", cert}, loginArgs: []string{"--cert", cert}},
	}
	for _, ft := range []string{"fido2", "piv"} {
		cred := randomCredentialHex(t)
		cases = append(cases, loginCase{factorType: ft, addArgs: []string{"--credential-hex", cred}, loginArgs: []string{"--credential-hex", cred}})
	}

	for _, tc := range cases {
		args := append([]string{"--output", "json", "auth", "factor", "add", "--user", userID,
			"--type", tc.factorType, "--label", "nobearer"}, tc.addArgs...)
		out, err = runCLIProto(t, node, proto, args...)
		if err != nil {
			t.Fatalf("[%s/%s] auth factor add: %v\noutput: %s", proto.name, tc.factorType, err, out)
		}

		args = append([]string{"--output", "json", "auth", "login", "--method", tc.factorType}, tc.loginArgs...)
		out, err = runCLIProto(t, node, proto, args...)
		if err != nil {
			t.Fatalf("[%s/%s] auth login: %v\noutput: %s", proto.name, tc.factorType, err, out)
		}
		var login authLoginCLIJSON
		if jerr := json.Unmarshal([]byte(out), &login); jerr != nil {
			t.Fatalf("[%s/%s] decode auth login JSON: %v\noutput: %s", proto.name, tc.factorType, jerr, out)
		}
		if login.UserID != u.ID {
			t.Fatalf("[%s/%s] auth login user_id = %d, want %d", proto.name, tc.factorType, login.UserID, u.ID)
		}
		var raw map[string]any
		if jerr := json.Unmarshal([]byte(out), &raw); jerr != nil {
			t.Fatalf("[%s/%s] decode auth login JSON object: %v\noutput: %s", proto.name, tc.factorType, jerr, out)
		}
		if key, ok := credentialKey(raw, ""); ok {
			t.Fatalf("[%s/%s] auth login response carries %q: a lookup with no verifiable proof must mint no bearer or session\noutput: %s",
				proto.name, tc.factorType, key, out)
		}
	}
}

// credentialKey walks a decoded JSON value and reports the first key path
// whose name contains a credential fragment.
func credentialKey(v any, path string) (string, bool) {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			p := path + "." + k
			lk := strings.ToLower(k)
			for _, frag := range credentialKeyFragments {
				if strings.Contains(lk, frag) {
					return p, true
				}
			}
			if found, ok := credentialKey(child, p); ok {
				return found, true
			}
		}
	case []any:
		for i, child := range x {
			if found, ok := credentialKey(child, fmt.Sprintf("%s[%d]", path, i)); ok {
				return found, true
			}
		}
	}
	return "", false
}
