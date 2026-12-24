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

package main

import (
	"encoding/json"
	"reflect"

	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

// bridgeTestUser is a test entity registered for E2E integration testing
// of the entity-to-SQL bridge. Entities are a core feature of the database
// and are always present — no build tags required.
type bridgeTestUser struct {
	ID    uint64  `json:"id"`
	Name  string  `json:"name"`
	Email string  `json:"email"`
	Age   int64   `json:"age"`
	Score float64 `json:"score"`
}

func init() {
	eType := reflect.TypeOf(bridgeTestUser{})
	_ = entity.Global().Register(&entity.Registration{
		EntityType: "bridge_users",
		StructType: eType,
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
		NewFunc:     func() any { return &bridgeTestUser{} },
		MarshalFunc: json.Marshal,
		UnmarshalFunc: func(data []byte) (any, error) {
			u := &bridgeTestUser{}
			if err := json.Unmarshal(data, u); err != nil {
				return nil, err
			}
			return u, nil
		},
	})
}
