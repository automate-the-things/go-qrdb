//go:build qrdb_sql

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

package sqltest

import (
	"context"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// CountingTableService counts the table definitions read through it and
// delegates every call, so a test can tell how many times a statement
// resolved a table.
type CountingTableService struct {
	service.TableServicer
	gets atomic.Int32
}

// GetTable implements service.TableServicer, counting the read.
func (c *CountingTableService) GetTable(ctx context.Context, database, name string) (*service.TableDef, error) {
	c.gets.Add(1)
	return c.TableServicer.GetTable(ctx, database, name)
}

// Gets returns the number of GetTable calls since the last Reset.
func (c *CountingTableService) Gets() int32 { return c.gets.Load() }

// Reset zeroes the count.
func (c *CountingTableService) Reset() { c.gets.Store(0) }

// CountTableReads makes h's registry serve its table catalog through a
// CountingTableService, which it returns.
func (h *Harness) CountTableReads() *CountingTableService {
	counting := &CountingTableService{TableServicer: h.TableSvc}
	if reg, ok := h.Registry.(*FakeRegistry); ok {
		reg.TableServiceFn = func(string, string) (service.TableServicer, error) {
			return counting, nil
		}
	}
	return counting
}
