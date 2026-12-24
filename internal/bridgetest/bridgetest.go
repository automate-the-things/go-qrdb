// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
