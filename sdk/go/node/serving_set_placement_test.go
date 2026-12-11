// Copyright (c) 2026 Jeremy Hahn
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

package node

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

type stubServingPolicies struct{}

func (*stubServingPolicies) ServingPolicy(context.Context, string) (*placement.ServingPolicy, bool, error) {
	return nil, false, nil
}

type stubNodeAttributes struct{}

func (*stubNodeAttributes) NodeAttributes(context.Context, string) (placement.NodeAttributes, error) {
	return placement.NodeAttributes{}, nil
}

type stubNodeAdmission struct{}

func (*stubNodeAdmission) AdmitNode(context.Context, string, string) error { return nil }

// TestWithServingSetPlacement_ReachesBuildServices proves the node option
// carries the policy source and both seams, through the merged server
// options, into the lifecycle.Infra BuildServices builds the scheduler from,
// on the path every node builder shares.
func TestWithServingSetPlacement_ReachesBuildServices(t *testing.T) {
	policies, attributes, admission := &stubServingPolicies{}, &stubNodeAttributes{}, &stubNodeAdmission{}
	var opts nodeOptions
	WithServingSetPlacement(policies, attributes, admission)(&opts)

	infra, err := withCryptoInfra(lifecycle.Infra{}, nil, mergeSeamOptions(opts, nil))
	require.NoError(t, err)
	require.Same(t, policies, infra.ServingPolicies)
	require.Same(t, attributes, infra.NodeAttributes)
	require.Same(t, admission, infra.NodeAdmission)

	// Without the option nothing is installed: placement is as before.
	infra, err = withCryptoInfra(lifecycle.Infra{}, nil, mergeSeamOptions(nodeOptions{}, nil))
	require.NoError(t, err)
	require.Nil(t, infra.ServingPolicies)
	require.Nil(t, infra.NodeAttributes)
	require.Nil(t, infra.NodeAdmission)
}

// A node whose boot has not completed moves nothing on a policy change.
func TestNode_ApplyServingSetPolicy_BeforeBootMovesNothing(t *testing.T) {
	res, err := (&Node{}).ApplyServingSetPolicy(context.Background(), "acme")
	if err != nil || res == nil || res.MovesCompleted != 0 {
		t.Fatalf("ApplyServingSetPolicy = %+v, %v; want nothing moved", res, err)
	}
}
