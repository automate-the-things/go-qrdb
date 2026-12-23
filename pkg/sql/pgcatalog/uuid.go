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

package pgcatalog

import (
	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression/function"
)

// PostgreSQL spells random-UUID generation two ways: gen_random_uuid()
// (built in since PostgreSQL 13, pgcrypto before that) and
// uuid_generate_v4() (the uuid-ossp extension, which
// gorm.io/driver/postgres installs with CREATE EXTENSION before creating
// any table whose primary key defaults to a generated uuid). Both produce
// a version-4 UUID, which is exactly what go-mysql-server's own UUID()
// implementation emits, so both names are served by that implementation
// rather than a duplicate. The CREATE EXTENSION statement itself is a
// no-op on the wire -- see pkg/sql/pgsql's noopPrefixes.

// NewGenRandomUUID returns PostgreSQL's gen_random_uuid().
func NewGenRandomUUID() sqle.Function {
	return sqle.Function0{Name: "gen_random_uuid", Fn: function.NewUUIDFunc}
}

// NewUUIDGenerateV4 returns uuid-ossp's uuid_generate_v4().
func NewUUIDGenerateV4() sqle.Function {
	return sqle.Function0{Name: "uuid_generate_v4", Fn: function.NewUUIDFunc}
}
