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

package server

import (
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// WatchHubOptions returns the hub options of a node's watch section:
// watch.buffer_size as every watcher's event buffer and watch.max_watchers as
// one watcher limit. Call it once per node and give the result to every hub
// the node builds, its own and its tenants' (TenantInfraConfig.WatchHub), so
// the cap bounds the node rather than each database. qrdbd, an sdk/go/node
// Node, the sdk/go/standalone server and the desktop's embedded server all
// build their hubs from it. Zero keeps the package
// default buffer and leaves the node unlimited.
func WatchHubOptions(cfg qrdbconfig.WatchConfig) []watch.HubOption {
	return []watch.HubOption{
		watch.WithEventBufferSize(cfg.BufferSize),
		watch.WithWatcherLimit(watch.NewWatcherLimit(cfg.MaxWatchers)),
	}
}
