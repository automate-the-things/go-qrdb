//go:build qrdb_sql

// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
//  1. GNU Affero General Public License v3.0 (AGPL-3.0)
//     See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
//  2. Commercial License
//     Contact licensing@automatethethings.com for commercial licensing options.
package node

import (
	"errors"
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"

	qrdbgorm "github.com/jeremyhahn/go-qrdb/sdk/go/gorm"
)

// GORM error translation over qrdb's in-process driver, with the STOCK
// gorm.io/driver/mysql dialector. Its translator recognises an engine error
// only when the error IS a go-sql-driver *mysql.MySQLError, so this is the
// end-to-end proof that qrdb's driver hands GORM the same error the MySQL wire
// port does.

type gormCity struct {
	ID   uint   `gorm:"primaryKey"`
	Name string `gorm:"size:64;unique"`
}

type gormCompany struct {
	ID   uint `gorm:"primaryKey"`
	Name string
}

type gormEmployee struct {
	ID        uint `gorm:"primaryKey"`
	Name      string
	CompanyID uint
	Company   gormCompany
}

// openStockGORM opens the stock MySQL dialector over a qrdb node:// pool,
// configured the same way qrdbgorm.Open configures it (NewConfig), so this
// test exercises the defaults a real caller gets rather than a hand-rolled
// approximation of them.
func openStockGORM(t *testing.T, database string) *gorm.DB {
	t.Helper()
	cfg := qrdbgorm.NewConfig()
	cfg.Conn = openNode(t, "node://memory?database="+database)
	db, err := gorm.Open(mysql.New(cfg), &gorm.Config{TranslateError: true})
	if err != nil {
		t.Fatalf("gorm.Open: %v", err)
	}
	return db
}

func TestStockGORM_DuplicateKeyIsErrDuplicatedKey(t *testing.T) {
	db := openStockGORM(t, "gormdup")
	if err := db.AutoMigrate(&gormCity{}); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	if err := db.Create(&gormCity{Name: "Kabul"}).Error; err != nil {
		t.Fatalf("first create: %v", err)
	}
	err := db.Create(&gormCity{Name: "Kabul"}).Error
	if !errors.Is(err, gorm.ErrDuplicatedKey) {
		t.Fatalf("duplicate create = %v (%T), want gorm.ErrDuplicatedKey (MySQL 1062)", err, err)
	}
}

func TestStockGORM_MissingParentIsErrForeignKeyViolated(t *testing.T) {
	db := openStockGORM(t, "gormfk")
	if err := db.AutoMigrate(&gormCompany{}, &gormEmployee{}); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	err := db.Omit("Company").Create(&gormEmployee{Name: "orphan", CompanyID: 4242}).Error
	if !errors.Is(err, gorm.ErrForeignKeyViolated) {
		t.Fatalf("orphan create = %v (%T), want gorm.ErrForeignKeyViolated (MySQL 1452)", err, err)
	}
}
