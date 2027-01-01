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
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newClusterCmd returns the cluster parent command: operations on the
// cluster as a whole rather than on one shard's membership.
func newClusterCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cluster",
		Short: "Cluster-wide operations",
	}
	cmd.AddCommand(newClusterFeaturesCmd())
	return cmd
}

// newClusterFeaturesCmd returns the cluster features parent command: the
// cluster feature gate's operator commands.
func newClusterFeaturesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "features",
		Short: "Manage the cluster feature gate",
	}
	cmd.AddCommand(newClusterFeaturesWithdrawCmd())
	return cmd
}

// newClusterFeaturesWithdrawCmd returns the cluster features withdraw
// subcommand: the operator's rollback of a cluster feature activation that
// has not committed.
func newClusterFeaturesWithdrawCmd() *cobra.Command {
	var assumeYes bool
	cmd := &cobra.Command{
		Use:   "withdraw <feature>",
		Short: "Withdraw a cluster feature's activation before it commits",
		Long: "Withdraw, on the connected node's system-shard replica, the activation of a gated " +
			"cluster feature, so the feature never turns on: the rollback for a mixed-release " +
			"cluster whose activation round waits on a node that will not upgrade. The decision " +
			"is recorded as withdrawn and every replica refuses the activation from then on. A " +
			"committed activation is permanent and is refused, as is a feature the connected " +
			"node's binary does not gate. Requires admin:feature_withdraw, which only the system " +
			"tenant can hold.\n\n" +
			"A withdrawal is sticky and has no undo command: the feature stays off until every " +
			"member that withdrew it has left the system shard. The command asks for " +
			"confirmation unless --assume-yes is given; a non-interactive stdin without " +
			"--assume-yes aborts.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !assumeYes {
				if err := confirmDestructiveOp(cmd, "cluster features withdraw",
					"Withdraw "+args[0]+"? It stays off until every member that withdrew it leaves the system shard; there is no undo."); err != nil {
					return err
				}
			}
			// The SDK refuses a transport without the capability with
			// *transport.CapabilityUnsupportedError (ClusterClient.WithdrawFeature).
			resp, err := client.Cluster().WithdrawFeature(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return printFeatureWithdrawal(resp)
		},
	}
	cmd.Flags().BoolVarP(&assumeYes, "assume-yes", "y", false,
		"Skip the interactive confirmation prompt")
	return cmd
}

// printFeatureWithdrawal writes the feature's decision record in the output
// format.
func printFeatureWithdrawal(resp *transport.FeatureWithdrawal) error {
	switch outputFormat {
	case "json":
		return printJSON(resp)
	case "yaml":
		return printYAML(resp)
	default:
		by := make([]string, 0, len(resp.WithdrawnBy))
		for _, id := range resp.WithdrawnBy {
			by = append(by, strconv.FormatUint(id, 10))
		}
		printTable([]string{"NODE_ID", "FEATURE", "DECISION", "WITHDRAWN_BY"}, [][]string{{
			orDash(resp.NodeID),
			resp.Feature,
			resp.Decision,
			orDash(strings.Join(by, ",")),
		}})
		return nil
	}
}
