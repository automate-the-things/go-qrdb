// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package command

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCommands(t *testing.T) {
	for program, build := range map[string]func(...string) *exec.Cmd{
		"bash": Bash, "git": Git, "go": Go, "make": Make, "sh": Sh,
	} {
		require.Equal(t, []string{program, "a b", "c"}, build("a b", "c").Args)
	}
	out, err := Sh("-c", `printf %s "$1"`, "sh", "one argument").Output()
	require.NoError(t, err)
	require.Equal(t, "one argument", string(out))
}
