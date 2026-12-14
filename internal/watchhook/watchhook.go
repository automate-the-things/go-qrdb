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

// Package watchhook carries package watch's options that are not public API
// to the listeners of this module that need them. It imports nothing, so
// package watch can set its variables without an import cycle; a caller
// type-asserts the value to the documented type.
package watchhook

// EtcdSemantics is set by package watch at init to a func() watch.WatchOption
// that gives a watch the etcd listener's semantics: a live revision's events
// in one response, and cancellation when a snapshot recovery replaces the
// store under the watch. Native watch callers have no such option.
var EtcdSemantics any
