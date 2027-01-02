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

// Package bridgetest holds the entity type the integration tests read through
// the entity-to-SQL bridge. Only a qrdbd built with the qrdb_bridgetest tag
// registers it; a release build does not link this package.
package bridgetest

import (
	"encoding/json"
	"reflect"

	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

// EntityType is the name of the entity type and of its SQL table.
const EntityType = "bridge_users"

// User is the test entity.
type User struct {
	ID    uint64  `json:"id"`
	Name  string  `json:"name"`
	Email string  `json:"email"`
	Age   int64   `json:"age"`
	Score float64 `json:"score"`
}

// Registration returns the registration of User, served by every database.
func Registration() *entity.Registration {
	return &entity.Registration{
		EntityType: EntityType,
		StructType: reflect.TypeOf(User{}),
		Fields: []entity.FieldMeta{
			{GoName: "ID", JSONName: "id", GoType: reflect.TypeOf(uint64(0)), GoKind: reflect.Uint64, IsPrimaryKey: true},
			{GoName: "Name", JSONName: "name", GoType: reflect.TypeOf(""), GoKind: reflect.String, Indexed: true},
			{GoName: "Email", JSONName: "email", GoType: reflect.TypeOf(""), GoKind: reflect.String, Indexed: true, Unique: true},
			{GoName: "Age", JSONName: "age", GoType: reflect.TypeOf(int64(0)), GoKind: reflect.Int64},
			{GoName: "Score", JSONName: "score", GoType: reflect.TypeOf(float64(0)), GoKind: reflect.Float64},
		},
		IDFieldJSON: "id",
		IDFieldGo:   "ID",
		Database:    "",
		CodecType:   "json",
		NewFunc:     func() any { return &User{} },
		MarshalFunc: json.Marshal,
		UnmarshalFunc: func(data []byte) (any, error) {
			u := &User{}
			if err := json.Unmarshal(data, u); err != nil {
				return nil, err
			}
			return u, nil
		},
	}
}
