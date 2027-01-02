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

package config

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"
)

// RegisterFlags adds one flag for every configuration key to flags, named from
// the key and with the key's default. The flag of a cluster key is hidden from
// the usage text. LoadWithFlags reads the flags that were set.
func RegisterFlags(flags *pflag.FlagSet) error {
	keys, err := configKeys()
	if err != nil {
		return err
	}
	for _, key := range keys {
		flag := flags.VarPF(&keyFlag{key: key, text: formatKeyValue(key.defaultValue)}, flagName(key.name), "",
			"Sets "+key.name+" ("+envName(key.name)+")")
		flag.Hidden = key.scope == scopeCluster
		if indirectType(key.typ).Kind() == reflect.Bool {
			flag.NoOptDefVal = "true"
		}
	}
	return nil
}

// flagName is the flag of key: raft-data-dir for raft.data_dir.
func flagName(key string) string {
	return strings.NewReplacer(".", "-", "_", "-").Replace(key)
}

// KeySet reports whether a flag in flags or an environment variable sets the
// key name, or, when name is a section, a key in it. The configuration file
// does not count.
func KeySet(flags *pflag.FlagSet, name string) bool {
	// RegisterFlags and LoadWithFlags return the error of a broken registry.
	keys, _ := configKeys()
	return slices.ContainsFunc(keys, func(key registryKey) bool {
		if key.name != name && !strings.HasPrefix(key.name, name+".") {
			return false
		}
		_, set := setFlagValue(flags, key.name)
		return set || os.Getenv(envName(key.name)) != ""
	})
}

// setFlagValue returns the value of key's flag and whether it was set.
func setFlagValue(flags *pflag.FlagSet, key string) (reflect.Value, bool) {
	if flags == nil {
		return reflect.Value{}, false
	}
	flag := flags.Lookup(flagName(key))
	if flag == nil || !flag.Changed {
		return reflect.Value{}, false
	}
	value, ok := flag.Value.(*keyFlag)
	if !ok {
		return reflect.Value{}, false
	}
	return value.value, true
}

// keyFlag is the flag of one configuration key. It implements pflag.Value.
type keyFlag struct {
	key registryKey
	// text is the value as written, the key's default until the flag is set.
	text string
	// value is the parsed value of a flag that was set.
	value reflect.Value
}

func (f *keyFlag) String() string { return f.text }

// Set parses text as the key's value. A flag given twice holds the last one.
func (f *keyFlag) Set(text string) error {
	value, err := parseKeyValue(f.key, text, "--"+flagName(f.key.name))
	if err != nil {
		return err
	}
	f.text, f.value = text, value
	return nil
}

// Type names the kind of value in the usage text.
func (f *keyFlag) Type() string {
	t := indirectType(f.key.typ)
	switch {
	case t == reflect.TypeFor[time.Duration]():
		return "duration"
	case t == reflect.TypeFor[[]string]():
		return "strings"
	case t.Kind() == reflect.Slice, t.Kind() == reflect.Map:
		return "yaml"
	}
	return t.Kind().String()
}

// formatKeyValue writes value the way parseKeyValue reads it. A nil pointer
// and an empty list or map are the empty string.
func formatKeyValue(value any) string {
	v := reflect.ValueOf(value)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return ""
		}
		v = v.Elem()
	}
	if items, ok := v.Interface().([]string); ok {
		return strings.Join(items, ",")
	}
	if v.Kind() != reflect.Slice && v.Kind() != reflect.Map {
		return fmt.Sprint(v.Interface())
	}
	if v.Len() == 0 {
		return ""
	}
	return flowYAML(v.Interface())
}
