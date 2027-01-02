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

//go:build !integration

package main

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// consoleWords are the words a key or a flag that switches a console would
// have in its name.
var consoleWords = []string{"console", "webui", "ui", "gui", "spa", "dashboard", "frontend"}

// namesAConsole reports whether name, a configuration key or a flag, has one
// of consoleWords in it as whole words.
func namesAConsole(name string) bool {
	words := "_" + strings.NewReplacer(".", "_", "-", "_", "[]", "").Replace(strings.ToLower(name)) + "_"
	return slices.ContainsFunc(consoleWords, func(word string) bool {
		return strings.Contains(words, "_"+word+"_")
	})
}

// configKeys returns the dotted name of every key the configuration file can
// hold: the fields of t, through pointers, lists and maps, at any depth.
func configKeys(t reflect.Type, prefix string, open []reflect.Type) []string {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Array || t.Kind() == reflect.Map {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || slices.Contains(open, t) {
		return nil
	}
	open = append(slices.Clone(open), t)
	var keys []string
	for i := range t.NumField() {
		field := t.Field(i)
		name, options, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name == "-" || !field.IsExported() {
			continue
		}
		if (field.Anonymous && name == "") || strings.Contains(options, "inline") {
			keys = append(keys, configKeys(field.Type, prefix, open)...)
			continue
		}
		if name == "" {
			name = strings.ToLower(field.Name)
		}
		keys = append(keys, prefix+name)
		keys = append(keys, configKeys(field.Type, prefix+name+".", open)...)
	}
	return keys
}

// TestConsole_NoKeyOrFlagSwitchesIt: whether a daemon serves the console is
// decided by its build. No key of the configuration file and no flag of start
// names one, in either build; a key's environment variable has the key's name.
func TestConsole_NoKeyOrFlagSwitchesIt(t *testing.T) {
	keys := configKeys(reflect.TypeFor[qrdbconfig.Config](), "", nil)
	// The walk saw the file's sections and what is in them.
	require.Contains(t, keys, "auth.enabled")
	require.Greater(t, len(keys), 100, "the walk of the configuration keys stopped early")
	for _, key := range keys {
		assert.False(t, namesAConsole(key), "configuration key %s names a console", key)
	}

	var flags []string
	newStartCmd().Flags().VisitAll(func(f *pflag.Flag) {
		flags = append(flags, f.Name)
		assert.False(t, namesAConsole(f.Name), "flag --%s names a console", f.Name)
		usage := strings.ToLower(f.Usage)
		for _, text := range []string{"web ui", "webui", "web console", "dashboard"} {
			assert.NotContains(t, usage, text, "the help of flag --%s", f.Name)
		}
	})
	require.Contains(t, flags, "config")
	require.Greater(t, len(flags), 50, "the walk of the flags stopped early")
}

// TestConsole_NoKeyOrFlagSwitchesIt_CanFail proves the name check sees a
// switch in each form, and leaves names alone that only hold the letters.
func TestConsole_NoKeyOrFlagSwitchesIt_CanFail(t *testing.T) {
	for _, name := range []string{"server.webui", "web-ui", "server.web_ui.enabled", "console-enabled", "ui", "server.ui.path"} {
		assert.True(t, namesAConsole(name), name)
	}
	for _, name := range []string{"server.grpc_web.enabled", "auth.required", "guid", "space_limit", "build"} {
		assert.False(t, namesAConsole(name), name)
	}
	type nested struct {
		WebUI bool `yaml:"webui"`
	}
	type file struct {
		Servers []*nested `yaml:"servers"`
		Named   map[string]nested
		Hidden  nested `yaml:"-"`
	}
	assert.ElementsMatch(t, []string{"servers", "servers.webui", "named", "named.webui"},
		configKeys(reflect.TypeFor[file](), "", nil))
}
