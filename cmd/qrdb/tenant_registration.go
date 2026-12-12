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
	"fmt"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newTenantRegistrationCmd builds `qrdb tenant registration`, which reads
// and sets a tenant's account registration mode.
func newTenantRegistrationCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "registration",
		Short: "Tenant account registration mode",
		Long: "Read or set whether a tenant accepts public account registration: " +
			"invite_only, open, or inherit (the node default auth.registration_mode).",
	}
	cmd.AddCommand(newTenantRegistrationSetCmd(), newTenantRegistrationGetCmd())
	return cmd
}

func newTenantRegistrationSetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "set <tenant-id> <invite_only|open|inherit>",
		Short: "Set a tenant's registration mode",
		Long: "Set a tenant's registration mode. Needs tenants:set_registration " +
			"(self-scoped for the tenant Admin). inherit clears the tenant's own value.",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := client.Tenants().SetTenantRegistration(cmd.Context(), &transport.SetTenantRegistrationRequest{
				TenantID: args[0],
				Mode:     args[1],
			})
			if err != nil {
				return err
			}
			return printTenantRegistration(resp)
		},
	}
}

func newTenantRegistrationGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <tenant-id>",
		Short: "Show a tenant's registration mode",
		Long:  "Show a tenant's own registration mode and the effective mode after the node default.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := client.Tenants().GetTenantRegistration(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return printTenantRegistration(resp)
		},
	}
}

func printTenantRegistration(r *transport.TenantRegistration) error {
	switch outputFormat {
	case "json":
		return printJSON(r)
	case "yaml":
		return printYAML(r)
	default:
		_, _ = fmt.Fprintf(outputWriter, "Tenant:     %s\n", r.TenantID)
		_, _ = fmt.Fprintf(outputWriter, "Mode:       %s\n", r.Mode)
		_, _ = fmt.Fprintf(outputWriter, "Effective:  %s\n", r.Effective)
		return nil
	}
}
