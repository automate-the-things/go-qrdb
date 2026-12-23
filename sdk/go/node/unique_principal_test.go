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

package node_test

import (
	"strconv"
	"sync/atomic"
	"time"
)

// principalSeq makes every principal name unique to its test: the
// permission role-grant registry is process-wide and has no unregister.
var principalSeq atomic.Int64

func uniquePrincipal(prefix string) string {
	return prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.FormatInt(principalSeq.Add(1), 10)
}
