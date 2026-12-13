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

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// featureWithdrawAdmin is an admin double implementing
// service.FeatureWithdrawer, recording the feature it was asked to withdraw.
type featureWithdrawAdmin struct {
	mockAdminService
	called bool
	got    feature.Feature
	resp   *service.FeatureWithdrawal
	err    error
}

var _ service.FeatureWithdrawer = (*featureWithdrawAdmin)(nil)

func (a *featureWithdrawAdmin) WithdrawFeature(_ context.Context, f feature.Feature) (*service.FeatureWithdrawal, error) {
	a.called = true
	a.got = f
	return a.resp, a.err
}

func TestFeatureWithdrawTool_ReturnsTheDecision(t *testing.T) {
	admin := &featureWithdrawAdmin{resp: &service.FeatureWithdrawal{
		NodeID: "node-a", Feature: "upgrade-probe", Decision: "withdrawn", WithdrawnBy: []uint64{1},
	}}
	res, err := handleFeatureWithdraw(admin)(context.Background(), buildCallToolRequest(t, "qrdb_feature_withdraw",
		map[string]any{"feature": "upgrade-probe"}))
	if err != nil {
		t.Fatalf("qrdb_feature_withdraw: %v", err)
	}
	if admin.got != "upgrade-probe" {
		t.Fatalf("service asked to withdraw %q, want upgrade-probe", admin.got)
	}
	var out service.FeatureWithdrawal
	if err := json.Unmarshal([]byte(resultText(t, res)), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.NodeID != "node-a" || out.Decision != "withdrawn" || !slices.Equal(out.WithdrawnBy, []uint64{1}) {
		t.Fatalf("result = %+v", out)
	}
}

func TestFeatureWithdrawTool_Refusals(t *testing.T) {
	ctx := context.Background()
	call := func(admin service.AdminServicer, args map[string]any) error {
		res, err := handleFeatureWithdraw(admin)(ctx, buildCallToolRequest(t, "qrdb_feature_withdraw", args))
		if err == nil && res != nil && res.IsError {
			return errors.New("tool error result")
		}
		return err
	}

	missing := &featureWithdrawAdmin{}
	if err := call(missing, nil); err == nil || missing.called {
		t.Fatalf("no feature: err = %v called = %v, want a refusal before the service", err, missing.called)
	}

	var activated *featuregate.WithdrawActivatedError
	if err := call(&featureWithdrawAdmin{err: &featuregate.WithdrawActivatedError{Feature: "guarded-writes"}},
		map[string]any{"feature": "guarded-writes"}); !errors.As(err, &activated) {
		t.Fatalf("committed activation = %v, want *featuregate.WithdrawActivatedError", err)
	}
	var unknown *featuregate.UnknownFeatureError
	if err := call(&featureWithdrawAdmin{err: &featuregate.UnknownFeatureError{Feature: "nope"}},
		map[string]any{"feature": "nope"}); !errors.As(err, &unknown) {
		t.Fatalf("feature not gated = %v, want *featuregate.UnknownFeatureError", err)
	}
	var toolErr *ToolError
	if err := call(&featureWithdrawAdmin{err: &featuregate.UnknownFeatureError{Feature: "nope"}},
		map[string]any{"feature": "nope"}); !errors.As(err, &toolErr) || toolErr.Tool != "qrdb_feature_withdraw" {
		t.Fatalf("service refusal = %v, want a qrdb_feature_withdraw ToolError", err)
	}

	var unsupported *service.FeatureWithdrawUnsupportedError
	if err := call(&mockAdminService{}, map[string]any{"feature": "x"}); !errors.As(err, &unsupported) {
		t.Fatalf("admin without the capability = %v", err)
	}
}

func TestToolFeatureWithdraw_Schema(t *testing.T) {
	tool := toolFeatureWithdraw()
	if tool.Name != "qrdb_feature_withdraw" {
		t.Fatalf("name = %q", tool.Name)
	}
	if !slices.Equal(tool.InputSchema.Required, []string{"feature"}) {
		t.Fatalf("required = %v, want [feature]", tool.InputSchema.Required)
	}
}
