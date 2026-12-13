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

// Package ceremonyopts releases the protected material a transport seals into
// service.CeremonyInitializeOptions. It is internal so that the release stays
// a transport detail and not part of the service package's public surface.
package ceremonyopts

import "github.com/jeremyhahn/go-qrdb/pkg/service"

// Release destroys the sealed SOPin and UserPin and the Secret buffer the
// options carry. The transport that built the options
// (holderwire.CeremonyInitFrom, holderpb.CeremonyInitFromPB, the MCP tool)
// defers it once CeremonyInitialize returns. Nil-safe; a second call is a
// no-op.
func Release(o *service.CeremonyInitializeOptions) {
	if o == nil {
		return
	}
	o.SOPin.Destroy()
	o.UserPin.Destroy()
	o.Secret.Destroy()
}
