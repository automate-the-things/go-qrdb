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

// bootstrap.go implements the canonical "bootstrap" client-side TOFU
// command group per docs/trust-bootstrap/cli.md.
//
// "init" is server-side first-touch ceremony; "bootstrap" establishes
// CA trust to a remote node from a fresh client. The two are distinct
// commands by design.
package main

import (
	"github.com/spf13/cobra"
)

// newBootstrapCmd builds the canonical "bootstrap" command group.
//
// auto    Pick the strongest available trust mode automatically.
// dane    DANE TLSA pinning.
// noise   Noise NK out-of-band trust establishment.
// spki    SPKI SHA-256 pin.
// direct  Direct CA bundle copy (operator-supplied trust root).
//
// The command surface mirrors the xkmsctl bootstrap group plus the
// new "direct" mode required by the locked canonical surface.
func newBootstrapCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "bootstrap",
		Short: "Trust bootstrap (auto, dane, noise, spki, direct)",
		Long: `Trust bootstrap for a fresh client establishing CA trust to a remote
node. Distinct from "init" which is server-side first-touch.

  auto    Pick the strongest available trust mode automatically
  dane    DANE TLSA pinning (RFC 6698)
  noise   Noise NK out-of-band trust handshake
  spki    SPKI SHA-256 pin
  direct  Direct CA bundle copy (operator-supplied trust root)`,
	}

	cmd.AddCommand(newBootstrapModeCmd("auto", "Auto-pick the strongest available trust mode"))
	cmd.AddCommand(newBootstrapModeCmd("dane", "DANE TLSA pinning"))
	cmd.AddCommand(newBootstrapModeCmd("noise", "Noise NK out-of-band trust handshake"))
	cmd.AddCommand(newBootstrapModeCmd("spki", "SPKI SHA-256 pin"))
	cmd.AddCommand(newBootstrapModeCmd("direct", "Direct CA bundle copy"))
	return cmd
}

// newBootstrapModeCmd creates a single bootstrap mode subcommand. The
// underlying TOFU implementation lives in xkms; qrdb exposes the
// command shape so the canonical surface is identical across binaries.
func newBootstrapModeCmd(mode, short string) *cobra.Command {
	return &cobra.Command{
		Use:   mode,
		Short: short,
		Args:  cobra.ArbitraryArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return &PendingBootstrapBackendError{Mode: mode}
		},
	}
}
