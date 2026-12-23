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

package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// putRefusingCatalog is a catalog whose every Update fails: a database record
// that cannot be written.
type putRefusingCatalog struct{ database.Catalog }

var _ database.Catalog = putRefusingCatalog{}

func (putRefusingCatalog) Update(context.Context, string, string, string, func(*database.DatabaseMeta) error) error {
	return catalogPutRefusedError{}
}

// catalogPutRefusedError is putRefusingCatalog's refusal.
type catalogPutRefusedError struct{}

func (catalogPutRefusedError) Error() string { return "catalog put refused" }
