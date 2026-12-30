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

// Command distribution is the reference distribution: a binary with the one
// plugin of its plugins.lock.
package main

import (
	"fmt"

	reference "example.com/qrdb/reference-plugin"
)

func main() { fmt.Println(reference.ID) }
