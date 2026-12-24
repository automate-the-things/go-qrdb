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

//go:build qrdb_bridgetest

package main

import (
	"github.com/jeremyhahn/go-qrdb/internal/bridgetest"
	"github.com/jeremyhahn/go-qrdb/pkg/entity"
)

// init registers the bridge_users test entity in the qrdbd the integration
// tests build with the qrdb_bridgetest tag. No release build sets the tag.
func init() {
	if err := entity.Global().Register(bridgetest.Registration()); err != nil {
		panic(err)
	}
}
