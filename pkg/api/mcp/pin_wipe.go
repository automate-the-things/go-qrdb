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

package mcp

import "github.com/jeremyhahn/go-qrdb/sdk/go/transport"

// wipePIN zeroes a decoded PIN buffer. The holder and ceremony tools call it
// on every PIN they decode into a transport request, on every return path.
// It is a variable only so a test can record the buffers it is handed and
// prove each one is zero once the handler returns; production code never
// reassigns it.
var wipePIN = func(p transport.Secret) { p.Wipe() }
