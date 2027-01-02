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
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestRunStart_ServesTenantEnrollment: a running daemon, standalone or raft,
// sets and answers a tenant's enrollment settings.
func TestRunStart_ServesTenantEnrollment(t *testing.T) {
	tests := []struct {
		name  string
		flags func(dir string, p daemonPorts) *startFlags
	}{
		{"standalone", func(dir string, p daemonPorts) *startFlags { return standaloneStartFlags(dir, p, "") }},
		{"raft", fullStartFlags},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			var admin, url string
			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				admin = "https://" + net.JoinHostPort(testBindHost, strconv.Itoa(p.admin))
				url = admin + "/v1/tenants/" + tenantid.System + "/enrollment"
				return runStartLaunch(t, tt.flags(dir, p), hookFired(serving))
			})
			defer func() {
				if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
					t.Errorf("runStart returned an error after a clean shutdown: %v", err)
				}
				resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
			}()
			client, err := daemonCAClient(dir)
			if err != nil {
				t.Fatal(err)
			}
			call := func(method, body string) enrollpolicy.Setting {
				t.Helper()
				req, err := http.NewRequest(method, url, strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = resp.Body.Close() }()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("%s enrollment = %d, want 200", method, resp.StatusCode)
				}
				var got enrollpolicy.Setting
				if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
					t.Fatal(err)
				}
				return got
			}
			if got := call(http.MethodGet, ""); !got.EKRequired || got.Set || got.EndorsementEnabled || got.EndorsementEnabledSet {
				t.Fatalf("settings before any set = %+v, want the default", got)
			}
			if got := call(http.MethodPut, `{"ek_required":false}`); got.EKRequired || !got.Set {
				t.Fatalf("set answered %+v, want ek_required false as stored", got)
			}
			// A raft node stores endorsement_enabled once its feature gate has
			// activated the setting.
			waitForActiveFeature(t, client, admin, featuregate.EnrollmentEndorsement)
			if got := call(http.MethodPut, `{"endorsement_enabled":true}`); !got.EndorsementEnabled || !got.EndorsementEnabledSet {
				t.Fatalf("set answered %+v, want endorsement_enabled true as stored", got)
			}
			if got := call(http.MethodGet, ""); got.EKRequired || !got.Set || !got.EndorsementEnabled || !got.EndorsementEnabledSet {
				t.Fatalf("settings after the sets = %+v, want ek_required false and endorsement_enabled true, both stored", got)
			}
		})
	}
}

// waitForActiveFeature waits until the capability report of the daemon at
// admin lists f active.
func waitForActiveFeature(t *testing.T, client *http.Client, admin string, f feature.Feature) {
	t.Helper()
	var report struct {
		ActiveFeatures []string `json:"activeFeatures"`
	}
	read := func() error {
		resp, err := client.Get(admin + "/capabilities")
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("capabilities = %d", resp.StatusCode)
		}
		return json.NewDecoder(resp.Body).Decode(&report)
	}
	deadline := time.Now().Add(90 * time.Second)
	for {
		err := read()
		if err == nil && slices.Contains(report.ActiveFeatures, string(f)) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the daemon did not report %s active: %v, %v", f, report.ActiveFeatures, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
