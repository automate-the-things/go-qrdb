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

// Package gorm connects GORM to qrdb's in-process database/sql driver
// through the stock gorm.io/driver/mysql dialector. It holds no dialector of
// its own: qrdb's SQL surface is go-mysql-server, which speaks MySQL, and
// sdk/go/driver returns go-sql-driver's *mysql.MySQLError for every engine
// error it classifies, so gorm.io/driver/mysql's clause rewriting, migrator
// and error translation apply unchanged.
//
// What this package adds is the qrdb half of the stock dialector's Config:
// the "qrdb" driver name, a DSN check that refuses the transports GORM cannot
// run over, and the string-size and datetime-precision defaults qrdb's
// engine is measured against.
//
//	import (
//	    "gorm.io/gorm"
//
//	    qrdbgorm "github.com/jeremyhahn/go-qrdb/sdk/go/gorm"
//	    _ "github.com/jeremyhahn/go-qrdb/sdk/go/driver/node" // registers node://
//	)
//
//	dialector, err := qrdbgorm.Open("node://memory?database=mydb")
//	if err != nil {
//	    return err
//	}
//	db, err := gorm.Open(dialector, &gorm.Config{TranslateError: true})
//
// The import is aliased because this package's name collides with
// gorm.io/gorm's. To reach a running qrdbd over its MySQL wire port, use
// gorm.io/driver/mysql's own Open with a go-sql-driver DSN; this package is
// only for the in-process schemes.
package gorm
