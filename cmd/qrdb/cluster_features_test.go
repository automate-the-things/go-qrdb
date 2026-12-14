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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// featureWithdrawAdmin is an admin service that also withdraws a cluster
// feature, recording the feature it was asked for.
type featureWithdrawAdmin struct {
	*fnAdminService
	got  feature.Feature
	resp *service.FeatureWithdrawal
	err  error
}

var _ service.FeatureWithdrawer = (*featureWithdrawAdmin)(nil)

func (a *featureWithdrawAdmin) WithdrawFeature(_ context.Context, f feature.Feature) (*service.FeatureWithdrawal, error) {
	a.got = f
	return a.resp, a.err
}

// executeClusterCmd runs the cluster command tree against an embedded
// transport over adminSvc in the given output format, returning its output.
func executeClusterCmd(t *testing.T, adminSvc service.AdminServicer, format string, args ...string) (string, error) {
	t.Helper()
	return executeClusterCmdIn(t, adminSvc, format, "", args...)
}

// executeClusterCmdIn is executeClusterCmd with stdin reading stdin.
func executeClusterCmdIn(t *testing.T, adminSvc service.AdminServicer, format, stdin string, args ...string) (string, error) {
	t.Helper()
	tr, err := embedded.New(&noopKVService{}, adminSvc)
	if err != nil {
		t.Fatalf("embedded.New() error: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient() error: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient, oldWriter, oldFormat := client, outputWriter, outputFormat
	t.Cleanup(func() { client, outputWriter, outputFormat = oldClient, oldWriter, oldFormat })
	client = sdkClient
	outputFormat = format
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newClusterCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetIn(strings.NewReader(stdin))
	cmd.SetArgs(args)
	execErr := cmd.ExecuteContext(context.Background())
	return buf.String(), execErr
}

func withdrawnAdmin() *featureWithdrawAdmin {
	return &featureWithdrawAdmin{fnAdminService: &fnAdminService{}, resp: &service.FeatureWithdrawal{
		NodeID: "node-a", Feature: "example-feature", Decision: "withdrawn", WithdrawnBy: []uint64{1, 3},
	}}
}


// TestClusterFeaturesWithdraw_AsksForConfirmation is PR #2320 review P2: a
// withdrawal is sticky and has no undo, so without --assume-yes the command
// asks first, and anything but yes, or no answer at all, sends nothing.
func TestClusterFeaturesWithdraw_AsksForConfirmation(t *testing.T) {
	for _, stdin := range []string{"", "n\n", "no\n"} {
		admin := withdrawnAdmin()
		out, err := executeClusterCmdIn(t, admin, "table", stdin, "features", "withdraw", "example-feature")
		var abort *UserAbortError
		if !errors.As(err, &abort) || abort.Op != "cluster features withdraw" {
			t.Fatalf("stdin %q: err = %v; want *UserAbortError for cluster features withdraw", stdin, err)
		}
		if admin.got != "" {
			t.Fatalf("stdin %q: withdrew %q without confirmation", stdin, admin.got)
		}
		if !strings.Contains(out, "no undo") {
			t.Fatalf("stdin %q: prompt %q does not say the withdrawal has no undo", stdin, out)
		}
	}
	for _, stdin := range []string{"y\n", "YES\n"} {
		admin := withdrawnAdmin()
		if _, err := executeClusterCmdIn(t, admin, "table", stdin, "features", "withdraw", "example-feature"); err != nil {
			t.Fatalf("stdin %q: %v", stdin, err)
		}
		if admin.got != "example-feature" {
			t.Fatalf("stdin %q: withdrew %q; want example-feature", stdin, admin.got)
		}
	}
	admin := withdrawnAdmin()
	if _, err := executeClusterCmdIn(t, admin, "table", "", "features", "withdraw", "-y", "example-feature"); err != nil || admin.got != "example-feature" {
		t.Fatalf("-y: withdrew %q, err %v; want example-feature without a prompt", admin.got, err)
	}
}

func TestClusterFeaturesWithdraw_Table(t *testing.T) {
	admin := withdrawnAdmin()
	out, err := executeClusterCmd(t, admin, "table", "features", "withdraw", "--assume-yes", "example-feature")
	if err != nil {
		t.Fatalf("cluster features withdraw: %v", err)
	}
	if admin.got != "example-feature" {
		t.Fatalf("service asked to withdraw %q, want example-feature", admin.got)
	}
	for _, want := range []string{"NODE_ID", "DECISION", "WITHDRAWN_BY", "node-a", "example-feature", "withdrawn", "1,3"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output %q lacks %q", out, want)
		}
	}
}

func TestClusterFeaturesWithdraw_JSON(t *testing.T) {
	out, err := executeClusterCmd(t, withdrawnAdmin(), "json", "features", "withdraw", "--assume-yes", "example-feature")
	if err != nil {
		t.Fatalf("cluster features withdraw: %v", err)
	}
	var got transport.FeatureWithdrawal
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("output %q is not JSON: %v", out, err)
	}
	if got.NodeID != "node-a" || got.Feature != "example-feature" || got.Decision != "withdrawn" || !slices.Equal(got.WithdrawnBy, []uint64{1, 3}) {
		t.Fatalf("decoded %+v, want node-a example-feature withdrawn [1 3]", got)
	}
}

func TestClusterFeaturesWithdraw_YAML(t *testing.T) {
	out, err := executeClusterCmd(t, withdrawnAdmin(), "yaml", "features", "withdraw", "--assume-yes", "example-feature")
	if err != nil {
		t.Fatalf("cluster features withdraw: %v", err)
	}
	if !strings.Contains(out, "decision: withdrawn") || !strings.Contains(out, "feature: example-feature") {
		t.Fatalf("output %q lacks the decision record", out)
	}
}

// Each refusal reaches the operator typed, not as text.
func TestClusterFeaturesWithdraw_Refusals(t *testing.T) {
	activated := withdrawnAdmin()
	activated.err = &featuregate.WithdrawActivatedError{Feature: "example-feature"}
	if _, err := executeClusterCmd(t, activated, "table", "features", "withdraw", "--assume-yes", "example-feature"); !errors.As(err, new(*featuregate.WithdrawActivatedError)) {
		t.Fatalf("withdraw of an activated feature = %v; want *featuregate.WithdrawActivatedError", err)
	}

	unknown := withdrawnAdmin()
	unknown.err = &featuregate.UnknownFeatureError{Feature: "example-feature"}
	if _, err := executeClusterCmd(t, unknown, "table", "features", "withdraw", "--assume-yes", "example-feature"); !errors.As(err, new(*featuregate.UnknownFeatureError)) {
		t.Fatalf("withdraw of an ungated feature = %v; want *featuregate.UnknownFeatureError", err)
	}

	var unsupported *transport.CapabilityUnsupportedError
	if _, err := executeClusterCmd(t, &fnAdminService{}, "table", "features", "withdraw", "--assume-yes", "example-feature"); !errors.As(err, &unsupported) {
		t.Fatalf("withdraw against an admin without the capability = %v; want *transport.CapabilityUnsupportedError", err)
	}
}

func TestClusterFeaturesWithdraw_NeedsOneFeature(t *testing.T) {
	for _, args := range [][]string{{"features", "withdraw"}, {"features", "withdraw", "a", "b"}} {
		if _, err := executeClusterCmd(t, withdrawnAdmin(), "table", args...); err == nil {
			t.Fatalf("cluster %s succeeded", strings.Join(args, " "))
		}
	}
}
