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
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	ekRequiredFlag         = "ek-required"
	endorsementEnabledFlag = "endorsement-enabled"
)

// newTenantEnrollmentCmd builds `qrdb tenant enrollment`, which reads and
// sets a tenant's enrollment settings.
func newTenantEnrollmentCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "enrollment",
		Short: "Tenant enrollment settings",
		Long: "Read or set a tenant's enrollment settings. ek-required says whether " +
			"device enrollment needs a TPM endorsement key (EK); it is true until the tenant sets it. " +
			"endorsement-enabled says whether a device may be enrolled by an administrator's endorsement; " +
			"it is false until the tenant sets it.",
	}
	cmd.AddCommand(newTenantEnrollmentSetCmd(), newTenantEnrollmentGetCmd())
	return cmd
}

func newTenantEnrollmentSetCmd() *cobra.Command {
	var ekRequired, endorsementEnabled bool
	cmd := &cobra.Command{
		Use:   "set <tenant-id> [--ek-required=<true|false>] [--endorsement-enabled=<true|false>]",
		Short: "Set a tenant's enrollment settings",
		Long: "Set the enrollment settings the flags name and leave every other one as it is. " +
			"Needs tenants:set_enrollment. The answer is the settings as stored.",
		Example: "  qrdb tenant enrollment set acme.example --ek-required=false\n" +
			"  qrdb tenant enrollment set acme.example --endorsement-enabled=true",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			req := &transport.SetTenantEnrollmentRequest{TenantID: args[0]}
			if cmd.Flags().Changed(ekRequiredFlag) {
				req.EKRequired = &ekRequired
			}
			if cmd.Flags().Changed(endorsementEnabledFlag) {
				req.EndorsementEnabled = &endorsementEnabled
			}
			resp, err := client.Tenants().SetTenantEnrollment(cmd.Context(), req)
			if err != nil {
				return err
			}
			return printTenantEnrollment(resp)
		},
	}
	cmd.Flags().BoolVar(&ekRequired, ekRequiredFlag, true, "whether device enrollment needs a TPM endorsement key")
	cmd.Flags().BoolVar(&endorsementEnabled, endorsementEnabledFlag, false, "whether a device may be enrolled by an administrator's endorsement")
	cmd.MarkFlagsOneRequired(ekRequiredFlag, endorsementEnabledFlag)
	return cmd
}

func newTenantEnrollmentGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <tenant-id>",
		Short: "Show a tenant's enrollment settings",
		Long:  "Show a tenant's enrollment settings, and whether each is stored or the default. Needs tenants:read.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := client.Tenants().GetTenantEnrollment(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return printTenantEnrollment(resp)
		},
	}
}

func printTenantEnrollment(e *transport.TenantEnrollment) error {
	switch outputFormat {
	case "json":
		return printJSON(e)
	case "yaml":
		return printYAML(e)
	default:
		_, _ = fmt.Fprintf(outputWriter, "Tenant:               %s\n", e.TenantID)
		_, _ = fmt.Fprintf(outputWriter, "EK required:          %t (%s)\n", e.EKRequired, settingSource(e.EKRequiredSet))
		_, _ = fmt.Fprintf(outputWriter, "Endorsement enabled:  %t (%s)\n", e.EndorsementEnabled, settingSource(e.EndorsementEnabledSet))
		if !e.UpdatedAt.IsZero() {
			_, _ = fmt.Fprintf(outputWriter, "Updated:              %s\n", e.UpdatedAt.Format(time.RFC3339))
		}
		if e.UpdatedBy != "" {
			_, _ = fmt.Fprintf(outputWriter, "Updated by:           %s\n", e.UpdatedBy)
		}
		return nil
	}
}

// settingSource says where a setting's value comes from.
func settingSource(stored bool) string {
	if stored {
		return "stored"
	}
	return "default"
}
