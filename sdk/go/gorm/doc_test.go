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

package gorm_test

import (
	"fmt"

	qrdbgorm "github.com/jeremyhahn/go-qrdb/sdk/go/gorm"
)

// Example builds a dialector for an in-process qrdb database. It does not
// open a connection, so it runs offline: the dialector is gorm.io/driver/mysql's,
// configured to open the DSN through qrdb's "qrdb" database/sql driver.
func Example() {
	dialector, err := qrdbgorm.Open("embedded://memory?database=example")
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(dialector.Name(), dialector.DriverName)
	// Output: mysql qrdb
}

// Example_networkTransport shows the refusal a network SQL DSN gets.
func Example_networkTransport() {
	_, err := qrdbgorm.Open("rest://db.example.com:8080/app")
	fmt.Println(err != nil)
	// Output: true
}
