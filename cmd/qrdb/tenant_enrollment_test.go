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
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// tenantEnrollmentOptions serves the tenants "acme" and "globex"; every set on
// globex loses to another writer.
func tenantEnrollmentOptions(t *testing.T) []embedded.Option {
	t.Helper()
	tenants := authtest.NewTenants(t, "acme", "globex")
	return []embedded.Option{
		embedded.WithTenantService(tenants),
		embedded.WithTenantEnrollment(servicetest.NewTenantEnrollment(t, tenants, nil, "globex")),
	}
}

// runTenantEnrollmentCmd returns a function that runs `qrdb tenant enrollment`
// against one client and answers what the command printed.
func runTenantEnrollmentCmd(t *testing.T) func(format string, args ...string) (string, error) {
	t.Helper()
	tr, err := embedded.New(&noopKVService{}, newMockAdminService(), tenantEnrollmentOptions(t)...)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient, oldWriter, oldFormat := client, outputWriter, outputFormat
	t.Cleanup(func() { client, outputWriter, outputFormat = oldClient, oldWriter, oldFormat })
	client = sdkClient

	return func(format string, args ...string) (string, error) {
		var buf bytes.Buffer
		outputWriter, outputFormat = &buf, format
		cmd := newTenantCmd()
		cmd.SilenceUsage, cmd.SilenceErrors = true, true
		cmd.SetOut(io.Discard)
		cmd.SetErr(io.Discard)
		cmd.SetArgs(append([]string{"enrollment"}, args...))
		err := cmd.ExecuteContext(t.Context())
		return buf.String(), err
	}
}

func TestTenantEnrollmentCmd_SetThenGet(t *testing.T) {
	run := runTenantEnrollmentCmd(t)

	out, err := run("table", "get", "acme")
	if err != nil || !strings.Contains(out, "true (default)") || !strings.Contains(out, "false (default)") || strings.Contains(out, "Updated") {
		t.Fatalf("get before a set = %v, %q; want the default and no update", err, out)
	}
	for _, value := range []string{"false", "true"} {
		if out, err = run("table", "set", "acme", "--ek-required="+value); err != nil || !strings.Contains(out, value+" (stored)") {
			t.Fatalf("set %s = %v, %q; want the stored value", value, err, out)
		}
		if out, err = run("table", "get", "acme"); err != nil || !strings.Contains(out, value+" (stored)") || !strings.Contains(out, "Updated:") {
			t.Fatalf("get after set %s = %v, %q; want the stored value and when it was set", value, err, out)
		}
	}
	// ek_required is stored true by now, and a set of the other leaves it.
	for _, value := range []string{"true", "false"} {
		want := "Endorsement enabled:  " + value + " (stored)"
		for _, args := range [][]string{{"set", "acme", "--endorsement-enabled=" + value}, {"get", "acme"}} {
			if out, err = run("table", args...); err != nil || !strings.Contains(out, want) || !strings.Contains(out, "EK required:          true (stored)") {
				t.Fatalf("%v = %v, %q; want %q and ek_required as it was", args, err, out, want)
			}
		}
	}
	if out, err = run("table", "set", "acme", "--ek-required=true", "--endorsement-enabled=true"); err != nil || strings.Count(out, "true (stored)") != 2 {
		t.Fatalf("set of both = %v, %q; want both stored", err, out)
	}
	if out, err = run("yaml", "get", "acme"); err != nil || !strings.Contains(out, "acme") {
		t.Fatalf("yaml get = %v, %q; want acme's settings", err, out)
	}
	out, err = run("json", "get", "acme")
	if err != nil {
		t.Fatalf("json get: %v", err)
	}
	var got transport.TenantEnrollment
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.TenantID != "acme" || !got.EKRequired || !got.EKRequiredSet || !got.EndorsementEnabled || !got.EndorsementEnabledSet || got.UpdatedAt.IsZero() {
		t.Fatalf("json get = %+v, %v; want acme's stored settings", got, err)
	}
}

func TestTenantEnrollmentCmd_Refusals(t *testing.T) {
	run := runTenantEnrollmentCmd(t)

	if out, err := run("table", "set", "acme"); err == nil || !strings.Contains(err.Error(), ekRequiredFlag) || !strings.Contains(err.Error(), endorsementEnabledFlag) {
		t.Errorf("a set that names no setting = %v, %q; want a refusal that names both flags", err, out)
	}
	if out, err := run("table", "set", "nosuchtenant", "--ek-required=false"); err == nil {
		t.Errorf("a set of an unknown tenant printed %q, want an error", out)
	}
	if out, err := run("table", "get", "nosuchtenant"); err == nil {
		t.Errorf("a get of an unknown tenant printed %q, want an error", out)
	}
	var contended *enrollpolicy.EnrollmentContendedError
	if out, err := run("table", "set", "globex", "--ek-required=false"); !errors.As(err, &contended) || out != "" {
		t.Errorf("a set that keeps losing = %v, %q; want an *enrollpolicy.EnrollmentContendedError and no output", err, out)
	}
	if out, err := run("table", "get", "acme"); err != nil || !strings.Contains(out, "true (default)") {
		t.Errorf("get after the refusals = %v, %q; want the default", err, out)
	}
}

func TestPrintTenantEnrollment_ShowsWhoSetIt(t *testing.T) {
	oldWriter, oldFormat := outputWriter, outputFormat
	t.Cleanup(func() { outputWriter, outputFormat = oldWriter, oldFormat })
	var buf bytes.Buffer
	outputWriter, outputFormat = &buf, "table"
	at := time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC)
	if err := printTenantEnrollment(&transport.TenantEnrollment{TenantID: "acme", EKRequiredSet: true, UpdatedAt: at, UpdatedBy: "alice"}); err != nil {
		t.Fatalf("printTenantEnrollment: %v", err)
	}
	for _, want := range []string{"acme", "false (stored)", "2026-03-04T05:06:07Z", "alice"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("output %q lacks %q", buf.String(), want)
		}
	}
}

func TestTenantBinding_SetThenGetEnrollment(t *testing.T) {
	conn := newTestConnectionBinding(t, &noopKVService{}, newMockAdminService(), tenantEnrollmentOptions(t)...)
	b := NewTenantBinding(testLogger(t), conn)
	required := false

	set, err := b.SetEnrollment(&transport.SetTenantEnrollmentRequest{TenantID: "acme", EKRequired: &required})
	if err != nil || set.TenantID != "acme" || set.EKRequired || !set.EKRequiredSet {
		t.Fatalf("SetEnrollment = %+v, %v; want acme without the EK requirement", set, err)
	}
	got, err := b.GetEnrollment("acme")
	if err != nil || got.EKRequired || !got.EKRequiredSet || !got.UpdatedAt.Equal(set.UpdatedAt) {
		t.Fatalf("GetEnrollment = %+v, %v; want %+v", got, err, set)
	}
	if _, err := b.SetEnrollment(&transport.SetTenantEnrollmentRequest{TenantID: "acme"}); !errors.Is(err, enrollpolicy.ErrNoSetting) {
		t.Fatalf("SetEnrollment without a setting = %v, want enrollpolicy.ErrNoSetting", err)
	}
	if _, err := b.GetEnrollment("nosuchtenant"); err == nil {
		t.Fatal("GetEnrollment of an unknown tenant succeeded, want an error")
	}
}

func TestTenantBinding_Enrollment_NotConnected(t *testing.T) {
	b := NewTenantBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	var notConnected *NotConnectedError
	if _, err := b.SetEnrollment(&transport.SetTenantEnrollmentRequest{TenantID: "acme"}); !errors.As(err, &notConnected) {
		t.Fatalf("SetEnrollment = %v, want *NotConnectedError", err)
	}
	if _, err := b.GetEnrollment("acme"); !errors.As(err, &notConnected) {
		t.Fatalf("GetEnrollment = %v, want *NotConnectedError", err)
	}
}
