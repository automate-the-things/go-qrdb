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

//go:build windows

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/windows"
)

// callerSID is the SID of the user running the test.
func callerSID(t testing.TB) *windows.SID {
	t.Helper()
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatalf("token user: %v", err)
	}
	return tu.User.Sid
}

// ownerOnlySDDL is a protected DACL granting the caller, SYSTEM and
// Administrators full access, with the caller as owner.
func ownerOnlySDDL(t testing.TB) string {
	me := callerSID(t).String()
	return "O:" + me + "D:P(A;;FA;;;" + me + ")(A;;FA;;;SY)(A;;FA;;;BA)"
}

// setFileSDDL replaces the owner and DACL of path with those in sddl;
// the DACL is protected, so nothing is inherited from the directory.
func setFileSDDL(t testing.TB, path, sddl string) {
	t.Helper()
	sd, err := windows.SecurityDescriptorFromString(sddl)
	if err != nil {
		t.Fatalf("SDDL %q: %v", sddl, err)
	}
	dacl, _, err := sd.DACL()
	if err != nil && !errors.Is(err, windows.ERROR_OBJECT_NOT_FOUND) {
		t.Fatalf("DACL: %v", err)
	}
	owner, _, err := sd.Owner()
	if err != nil {
		t.Fatalf("owner: %v", err)
	}
	info := windows.SECURITY_INFORMATION(windows.DACL_SECURITY_INFORMATION | windows.PROTECTED_DACL_SECURITY_INFORMATION)
	if owner != nil {
		info |= windows.OWNER_SECURITY_INFORMATION
	}
	if err := windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, info, owner, nil, dacl, nil); err != nil {
		t.Fatalf("set security on %s: %v", path, err)
	}
}

// restrictTestPINFile gives a test PIN file an owner-only DACL: the mode
// passed to os.WriteFile means nothing on Windows.
func restrictTestPINFile(t testing.TB, path string) {
	t.Helper()
	setFileSDDL(t, path, ownerOnlySDDL(t))
}

func TestCheckPINFileDACL_Windows(t *testing.T) {
	me := callerSID(t).String()
	cases := []struct {
		name, sddl, refusal string
	}{
		{"owner only", ownerOnlySDDL(t), ""},
		{"owner SYSTEM admins plus deny and inherit-only", "O:" + me + "D:P(A;;FA;;;" + me + ")(A;;FA;;;SY)(A;;FA;;;BA)(D;;FA;;;WD)(A;OIIO;FA;;;WD)", ""},
		{"owned by Administrators", "O:BAD:P(A;;FA;;;BA)(A;;FA;;;SY)", ""},
		{"Everyone may read", "O:" + me + "D:P(A;;FA;;;" + me + ")(A;;FR;;;WD)", "DACL grants S-1-1-0 access"},
		{"Users may read", "O:" + me + "D:P(A;;FA;;;" + me + ")(A;;FR;;;BU)", "DACL grants S-1-5-32-545 access"},
		{"NULL DACL", "O:" + me + "D:NO_ACCESS_CONTROL", "has no DACL"},
		{"owned by Users", "O:BUD:P(A;;FA;;;" + me + ")", "owned by S-1-5-32-545"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sd, err := windows.SecurityDescriptorFromString(tc.sddl)
			if err != nil {
				t.Fatalf("SDDL: %v", err)
			}
			err = checkPINFileDACL(sd, callerSID(t), `C:\pin`)
			if tc.refusal == "" {
				if err != nil {
					t.Fatalf("want accepted, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.refusal) || !strings.Contains(err.Error(), "icacls") {
				t.Fatalf("want refusal %q with an icacls fix, got %v", tc.refusal, err)
			}
		})
	}
}

func TestReadPINFile_WindowsDACL(t *testing.T) {
	me := callerSID(t).String()
	write := func(t *testing.T, sddl string) *pinInput {
		t.Helper()
		path := filepath.Join(t.TempDir(), "pin")
		if err := os.WriteFile(path, []byte("2468\r\n"), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		setFileSDDL(t, path, sddl)
		return &pinInput{flag: "so-pin", label: "SO PIN", file: path}
	}

	got, err := readPINFile(write(t, ownerOnlySDDL(t)))
	if err != nil || string(got) != "2468" {
		t.Fatalf("owner-only file: %q %v", got, err)
	}
	for name, sddl := range map[string]string{
		"Everyone": "O:" + me + "D:P(A;;FA;;;" + me + ")(A;;FR;;;WD)",
		"Users":    "O:" + me + "D:P(A;;FA;;;" + me + ")(A;;FR;;;BU)",
		"NULL":     "O:" + me + "D:NO_ACCESS_CONTROL",
	} {
		t.Run(name, func(t *testing.T) {
			var pe *PINInputError
			if _, err := readPINFile(write(t, sddl)); !errors.As(err, &pe) || !strings.Contains(pe.Reason, "icacls") {
				t.Fatalf("want PINInputError with an icacls fix, got %v", err)
			}
		})
	}
}
