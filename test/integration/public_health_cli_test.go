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

//go:build integration

package integration_test

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

// TestPublicHealth_CLI_NoCertificate_PerProtocol drives the qrdb binary
// against a real qrdbd on every transport with no client certificate:
// `admin health`, a publicverbs.Table verb, succeeds and prints the status,
// and `admin status` and `kv get`, which need an identity, exit non-zero
// with the typed unauthenticated refusal (ruling 264(b): Connect succeeds,
// the first authenticated call is refused). The same `admin status` with the
// operator's certificate is the control that the command exists and is
// served, so its refusal is the missing certificate's alone.
func TestPublicHealth_CLI_NoCertificate_PerProtocol(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range invitationProtocols {
		t.Run(proto.name, func(t *testing.T) {
			anon := unauthenticatedArgsFor(node, proto)

			out, err := runCLI(t, node.cli, append(append([]string{}, anon...), "admin", "health")...)
			if err != nil {
				t.Fatalf("[%s] admin health with no certificate: %v\noutput: %s", proto.name, err, out)
			}
			if !strings.Contains(strings.ToLower(out), "status") {
				t.Fatalf("[%s] admin health with no certificate printed no status: %s", proto.name, out)
			}

			if out, err := runCLIProto(t, node, proto, "admin", "status"); err != nil {
				t.Fatalf("[%s] admin status with a certificate (control): %v\noutput: %s", proto.name, err, out)
			}

			for _, cmd := range [][]string{{"admin", "status"}, {"kv", "get", "public-health-probe"}} {
				out, err = runCLI(t, node.cli, append(append([]string{}, anon...), cmd...)...)
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() == 0 {
					t.Fatalf("[%s] %v with no certificate: err %v, want a non-zero exit: %s", proto.name, cmd, err, out)
				}
				if strings.Contains(strings.ToLower(out), "unknown command") {
					t.Fatalf("[%s] %v is not a command: %s", proto.name, cmd, out)
				}
				// Every transport, REST's 401 included, names the refusal
				// unauthenticated.
				if !strings.Contains(strings.ToLower(out), "unauthenticated") {
					t.Fatalf("[%s] %v with no certificate: want the typed unauthenticated refusal, got: %s", proto.name, cmd, out)
				}
			}
		})
	}
}
