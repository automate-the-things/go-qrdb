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

package keyalg

import "fmt"

// UnsupportedError reports an algorithm name or key type the software
// implementation does not support.
type UnsupportedError struct {
	// Name is the refused algorithm name, or the Go type of the refused key.
	Name string
}

// Error implements error.
func (e *UnsupportedError) Error() string {
	return fmt.Sprintf("keyalg: unsupported key algorithm %q", e.Name)
}

// KeyError reports a key that could not be generated, encoded or decoded.
type KeyError struct {
	// Op is what failed.
	Op string
	// Err is the cause.
	Err error
}

// Error implements error.
func (e *KeyError) Error() string {
	return fmt.Sprintf("keyalg: %s private key: %v", e.Op, e.Err)
}

// Unwrap returns the cause.
func (e *KeyError) Unwrap() error { return e.Err }
