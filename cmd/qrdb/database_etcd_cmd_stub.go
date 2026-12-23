//go:build !qrdb_etcd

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

// addDatabaseUpdateEtcdCmd is a no-op without qrdb_etcd: there is no etcd
// wire protocol to configure, so "database update-etcd" does not exist on
// this binary. See database_etcd_cmd.go for the qrdb_etcd counterpart.
func addDatabaseUpdateEtcdCmd(_ *cobra.Command) {}

// addDatabaseCreateEtcdFlags registers no flags without qrdb_etcd and
// returns a no-op apply function, so "database create" has no --etcd,
// --etcd-listen-addr or --etcd-advertise-urls flag on this binary. See
// database_etcd_cmd.go for the qrdb_etcd counterpart.
func addDatabaseCreateEtcdFlags(_ *cobra.Command) func(*transport.CreateDatabaseRequest) {
	return func(*transport.CreateDatabaseRequest) {}
}
