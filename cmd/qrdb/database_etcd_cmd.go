//go:build qrdb_etcd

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
	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// addDatabaseUpdateEtcdCmd adds the "database update-etcd" subcommand to
// parent. Built only under qrdb_etcd. See database_etcd_cmd_stub.go for
// the !qrdb_etcd counterpart.
func addDatabaseUpdateEtcdCmd(parent *cobra.Command) {
	parent.AddCommand(newDatabaseUpdateEtcdCmd())
}

// newDatabaseUpdateEtcdCmd creates the "database update-etcd" subcommand.
func newDatabaseUpdateEtcdCmd() *cobra.Command {
	var (
		enabled       bool
		disabled      bool
		listenAddr    string
		advertiseURLs []string
	)

	cmd := &cobra.Command{
		Use:   "update-etcd <name>",
		Short: "Update etcd protocol configuration",
		Long:  "Update the etcd wire protocol configuration for a database.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			name := args[0]

			req := transport.UpdateDatabaseEtcdRequest{
				Name:                name,
				Enabled:             enabled,
				ListenAddr:          listenAddr,
				AdvertiseClientURLs: advertiseURLs,
			}

			info, err := client.Database().UpdateDatabaseEtcd(cmd.Context(), req)
			if err != nil {
				return err
			}

			return printDatabaseInfo(info)
		},
	}

	cmd.Flags().BoolVar(&enabled, "enabled", false, "Enable etcd wire protocol")
	cmd.Flags().BoolVar(&disabled, "disabled", false, "Disable etcd wire protocol")
	cmd.Flags().StringVar(&listenAddr, "listen-addr", "", "Etcd listen address")
	cmd.Flags().StringSliceVar(&advertiseURLs, "advertise-urls", nil, "Etcd advertise client URLs")
	cmd.MarkFlagsMutuallyExclusive("enabled", "disabled")

	return cmd
}

// addDatabaseCreateEtcdFlags registers the etcd flags on the "database
// create" command and returns a function that applies them to a
// CreateDatabaseRequest. Built only under qrdb_etcd. See
// database_etcd_cmd_stub.go for the !qrdb_etcd counterpart.
func addDatabaseCreateEtcdFlags(cmd *cobra.Command) func(*transport.CreateDatabaseRequest) {
	var (
		etcd              bool
		etcdListenAddr    string
		etcdAdvertiseURLs []string
	)

	cmd.Flags().BoolVar(&etcd, "etcd", false, "Enable etcd wire protocol compatibility")
	cmd.Flags().StringVar(&etcdListenAddr, "etcd-listen-addr", "localhost:2379", "Etcd listen address")
	cmd.Flags().StringSliceVar(&etcdAdvertiseURLs, "etcd-advertise-urls", nil, "Etcd advertise client URLs")

	return func(req *transport.CreateDatabaseRequest) {
		if etcd {
			req.Protocol.Etcd = &transport.EtcdProtocolConfig{
				Enabled:             true,
				ListenAddr:          etcdListenAddr,
				AdvertiseClientURLs: etcdAdvertiseURLs,
			}
		}
	}
}
