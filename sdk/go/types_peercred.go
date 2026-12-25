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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/auth"

// Peer-credential identity (SPEC iam-exposure item (6)). An embedder that
// admits local callers by the operating-system identity of the process at
// the other end of the Unix socket reaches the server's own types and
// authenticator here; the SDK aliases them and never re-decides.

// PeerCredential is the operating-system identity (uid, gid, pid) of the
// process at the other end of a Unix-domain socket, as the kernel reported it
// at connect time (SO_PEERCRED on Linux). It is never taken from anything the
// peer sends. (Aliases pkg/auth.PeerCredential.)
type PeerCredential = auth.PeerCredential

// WithPeerCredential returns a context carrying the peer credential of the
// connection a request arrived on. The Unix transport is the only caller in
// the server. (Aliases pkg/auth.WithPeerCredential.)
var WithPeerCredential = auth.WithPeerCredential

// PeerCredentialFromContext returns the peer credential WithPeerCredential
// bound into ctx, and whether one was bound.
// (Aliases pkg/auth.PeerCredentialFromContext.)
var PeerCredentialFromContext = auth.PeerCredentialFromContext

// MethodPeerCred is the name the peer-credential authenticator reports, and
// the token an account's permitted authentication methods (User.AuthMethods)
// name it by. (Aliases pkg/auth.MethodPeerCred.)
const MethodPeerCred = auth.MethodPeerCred

// PeerCredentialMapping binds a local Unix account (exactly one of UID and
// GID) to a go-qrdb account by tenant and username. It names an account,
// never a role: the bound account's roles decide.
// (Aliases pkg/auth.PeerCredentialMapping.)
type PeerCredentialMapping = auth.PeerCredentialMapping

// PeerCredentialAuthenticator authenticates a caller on a local socket by the
// peer credential the transport read from the socket, through mappings from
// uid or gid to a go-qrdb account. A uid mapping wins over a gid mapping; a
// peer no mapping names is refused (default deny). Register it with the
// node's WithAuthenticators. (Aliases pkg/auth.PeerCredentialAuthenticator.)
type PeerCredentialAuthenticator = auth.PeerCredentialAuthenticator

// NewPeerCredentialAuthenticator returns a PeerCredentialAuthenticator over a
// copy of mappings. (Aliases pkg/auth.NewPeerCredentialAuthenticator.)
var NewPeerCredentialAuthenticator = auth.NewPeerCredentialAuthenticator
