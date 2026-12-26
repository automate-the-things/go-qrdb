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

package raft_test

import (
	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
	"github.com/jeremyhahn/go-qrdb/pkg/raftadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// HostAdapter and BootstrapAdapter are whole node hosts: each is the data host
// the data services take and the Raft-admin host the admin services take. The
// assertions live in an external test package, with no build constraint,
// because pkg/backend/raft does not import the service layer it serves.
var (
	_ service.Host   = (*raftbackend.HostAdapter)(nil)
	_ raftadmin.Host = (*raftbackend.HostAdapter)(nil)
	_ service.Host   = (*raftbackend.BootstrapAdapter)(nil)
	_ raftadmin.Host = (*raftbackend.BootstrapAdapter)(nil)
)
