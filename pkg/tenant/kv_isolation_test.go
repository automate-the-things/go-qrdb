// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

// isolationFor is the isolation type a test that runs against svc creates
// its tenant with. Every tenant is isolated (ruling 1897): the seal-backed
// TenantService takes barrier, the default. The seal-less kvTenantService
// refuses barrier and raft and still accepts volume -- main's behaviour for
// a node without a seal, kept while owner question Q2 is open -- so a test
// running on it creates a volume tenant.
func isolationFor(svc any) IsolationType {
	if _, kv := svc.(*kvTenantService); kv {
		return IsolationVolume
	}
	return IsolationBarrier
}
