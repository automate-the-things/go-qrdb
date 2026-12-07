// Copyright 2026 Jeremy Hahn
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

//go:build !unix && !windows

package main

import (
	"errors"
	"os"
)

// errPINFileUnsupported: a PIN file needs an owner and access check this
// platform has no implementation of (unix checks the mode and uid,
// Windows the DACL); use the prompt or --<pin>-stdin.
var errPINFileUnsupported = errors.New("PIN files are supported on unix and Windows only; use the prompt or --<pin>-stdin")

func openPINFile(string) (*os.File, error) { return nil, errPINFileUnsupported }

func checkPINFileAccess(*os.File, os.FileInfo) error { return errPINFileUnsupported }
