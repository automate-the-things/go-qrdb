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
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// openPINFile opens path for reading without following a final symlink
// or junction (FILE_FLAG_OPEN_REPARSE_POINT, the O_NOFOLLOW of the unix
// side); checkPINFileAccess then refuses a reparse point, and the caller
// refuses anything but a regular file.
func openPINFile(path string) (*os.File, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	h, err := windows.CreateFile(p, windows.GENERIC_READ, windows.FILE_SHARE_READ, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

// checkPINFileAccess is the Windows counterpart of the unix mode and owner
// check: it reads the security descriptor of the open handle (so the file
// checked is the file read) and accepts it only when checkPINFileDACL does.
func checkPINFileAccess(f *os.File, fi os.FileInfo) error {
	if d, ok := fi.Sys().(*syscall.Win32FileAttributeData); ok && d.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return errors.New("is a reparse point (symlink or junction)")
	}
	sd, err := windows.GetSecurityInfo(windows.Handle(f.Fd()), windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return fmt.Errorf("cannot read the security descriptor: %w", err)
	}
	tu, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return fmt.Errorf("cannot read the caller's SID: %w", err)
	}
	return checkPINFileDACL(sd, tu.User.Sid, f.Name())
}

// checkPINFileDACL accepts a PIN file whose owner is the caller, SYSTEM or
// the Administrators group, and whose DACL grants access to nobody but the
// owner, SYSTEM and Administrators. Deny entries and inherit-only entries
// (which grant nothing on the file itself) are ignored; any other allow
// entry, an entry type it cannot read, or a missing (NULL) DACL, which
// grants everyone full access, refuses the file with the icacls command
// that fixes it.
func checkPINFileDACL(sd *windows.SECURITY_DESCRIPTOR, caller *windows.SID, path string) error {
	fix := fmt.Sprintf(`restrict it to you, SYSTEM and Administrators: icacls "%s" /inheritance:r /grant:r "%%USERNAME%%:R"`, path)
	system, err := windows.CreateWellKnownSid(windows.WinLocalSystemSid)
	if err != nil {
		return err
	}
	admins, err := windows.CreateWellKnownSid(windows.WinBuiltinAdministratorsSid)
	if err != nil {
		return err
	}
	privileged := func(s *windows.SID) bool { return s.Equals(system) || s.Equals(admins) }

	owner, _, err := sd.Owner()
	if err != nil || owner == nil {
		return errors.New("cannot read the file owner")
	}
	if !owner.Equals(caller) && !privileged(owner) {
		return fmt.Errorf("owned by %s, not the caller (%s); take ownership: icacls \"%s\" /setowner \"%%USERNAME%%\"", owner, caller, path)
	}
	dacl, _, err := sd.DACL()
	if errors.Is(err, windows.ERROR_OBJECT_NOT_FOUND) || (err == nil && dacl == nil) {
		return fmt.Errorf("has no DACL, so everyone has full access; %s", fix)
	}
	if err != nil {
		return fmt.Errorf("cannot read the DACL: %w", err)
	}
	for i := range uint32(dacl.AceCount) {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(dacl, i, &ace); err != nil {
			return fmt.Errorf("cannot read DACL entry %d: %w", i, err)
		}
		if ace.Header.AceFlags&windows.INHERIT_ONLY_ACE != 0 {
			continue
		}
		switch ace.Header.AceType {
		case windows.ACCESS_DENIED_ACE_TYPE:
			continue
		case windows.ACCESS_ALLOWED_ACE_TYPE:
		default:
			return fmt.Errorf("DACL entry %d has type %d, which this check does not accept; %s", i, ace.Header.AceType, fix)
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
		if sid.Equals(owner) || privileged(sid) {
			continue
		}
		return fmt.Errorf("DACL grants %s access; %s, then icacls \"%s\" /remove:g *%s", sid, fix, path, sid)
	}
	return nil
}
