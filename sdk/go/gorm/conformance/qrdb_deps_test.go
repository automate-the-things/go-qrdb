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

//go:build gormconformance

package tests_test

// The upstream test files are not in the repository, so a `go mod tidy` in a
// clean checkout does not see what they import, drops those modules from go.mod
// and leaves a suite that does not compile. These imports are the modules that
// only the upstream files name: with them, tidy gives one answer whether or not
// `make gorm-suite-sync` has run.
import (
	_ "github.com/google/uuid"
	_ "github.com/jinzhu/now"
	_ "github.com/lib/pq"
	_ "github.com/stretchr/testify/assert"
	_ "gorm.io/driver/gaussdb"
)
