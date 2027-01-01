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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-viper/mapstructure/v2"
	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
	"github.com/spf13/pflag"
)

// configKeys returns the registry of Config, built once.
var configKeys = sync.OnceValues(func() ([]registryKey, error) {
	return buildRegistry(reflect.TypeOf(Config{}))
})

// InvalidConfigError holds everything that is wrong with a configuration:
// each unknown key, each value that does not parse and each failed check.
// errors.As and errors.Is reach every one of them.
type InvalidConfigError struct {
	Errs []error
}

func (e *InvalidConfigError) Error() string {
	if len(e.Errs) == 1 {
		return e.Errs[0].Error()
	}
	var msg strings.Builder
	fmt.Fprintf(&msg, "config: %d errors:", len(e.Errs))
	for _, err := range e.Errs {
		msg.WriteString("\n  " + err.Error())
	}
	return msg.String()
}

func (e *InvalidConfigError) Unwrap() []error { return e.Errs }

// errorList collects the errors of one configuration.
type errorList []error

// add appends err, or the errors it holds when it is an InvalidConfigError.
// An error that only wraps one stays whole, so its own text is not lost. A nil
// err adds nothing.
func (l *errorList) add(err error) {
	if err == nil {
		return
	}
	// all is found in err, so err is found in all only when they are the same.
	var all *InvalidConfigError
	if errors.As(err, &all) && errors.Is(all, err) {
		*l = append(*l, all.Errs...)
		return
	}
	*l = append(*l, err)
}

// err returns an InvalidConfigError of the collected errors, nil without one.
func (l errorList) err() error {
	if len(l) == 0 {
		return nil
	}
	return &InvalidConfigError{Errs: l}
}

// Load returns the configuration of defaults, the YAML file at path and the
// environment. It is LoadWithFlags without flags.
func Load(path string) (*Config, error) {
	return LoadWithFlags(path, nil)
}

// LoadWithFlags builds the configuration from, lowest precedence first: the
// defaults, the YAML file at path, the QRDB_ environment variables, and those
// flags of RegisterFlags in flags that were set. An empty path reads no file,
// nil flags reads none; the environment is read either way.
//
// An error is a *LoadError when the file cannot be read or decoded, and
// otherwise an *InvalidConfigError with every unknown key, every value that
// does not parse and every failed check of Validate. A file that has unknown
// keys and does not decode either is an *InvalidConfigError of both.
func LoadWithFlags(path string, flags *pflag.FlagSet) (*Config, error) {
	keys, err := configKeys()
	if err != nil {
		return nil, err
	}
	var errs errorList
	cfg := DefaultConfig()
	if path != "" {
		if cfg, err = loadFile(path, &errs); err != nil {
			if len(errs) == 0 {
				return nil, err
			}
			// A misspelled key can be why the rest does not decode.
			errs.add(err)
			return nil, errs.err()
		}
	}
	target := reflect.ValueOf(cfg).Elem()
	for _, key := range keys {
		// An empty variable counts as not set.
		if text := os.Getenv(envName(key.name)); text != "" {
			value, err := parseKeyValue(key, text, envName(key.name))
			if err != nil {
				errs.add(err)
			} else {
				fieldOfKey(target, key.name).Set(value)
			}
		}
		overrideEntries(key, target)
		if value, ok := setFlagValue(flags, key.name); ok {
			fieldOfKey(target, key.name).Set(value)
		}
	}

	// A configuration that names no database gets the system one.
	if len(cfg.Databases) == 0 {
		backend := cfg.Storage.Backend
		if backend == "" {
			backend = "pebble"
		}
		cfg.Databases = []DatabaseConfig{{Name: "system", Backend: backend}}
	}

	// The join listener binds where every other listener of the node does, unless
	// it is given a host of its own.
	if cfg.ClusterJoin.ListenHost == "" {
		cfg.ClusterJoin.ListenHost = cfg.Server.Host
	}

	errs.add(cfg.Validate())
	if err := errs.err(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// loadFile returns the defaults overlaid by the YAML file at path. It adds
// each key the schema does not know to errs and goes on.
func loadFile(path string, errs *errorList) (*Config, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, &LoadError{Path: path, Err: err}
	}
	unknown, err := unknownFields(path, data)
	if err != nil {
		return nil, err
	}
	for _, e := range unknown {
		errs.add(e)
	}
	v, err := newConfigViper(path)
	if err != nil {
		return nil, err
	}
	cfg := DefaultConfig()
	if err := v.Unmarshal(cfg, func(dc *mapstructure.DecoderConfig) {
		dc.TagName = "yaml"
	}); err != nil {
		return nil, &LoadError{Path: path, Err: err}
	}
	if err := restoreProviderKeyCase(cfg, data); err != nil {
		return nil, &LoadError{Path: path, Err: err}
	}
	return cfg, nil
}

// envName is the environment variable of key: QRDB_RAFT_DATA_DIR for
// raft.data_dir.
func envName(key string) string {
	return envPrefix + "_" + strings.ToUpper(strings.ReplaceAll(key, ".", "_"))
}

// overrideEntries replaces each entry of a map of strings with the variable
// named from the key and the entry, where that variable is set:
// QRDB_STORAGE_OBJSTORE_SETTINGS_REGION for the entry region of
// storage.objstore.settings. It adds no entry: a variable's name does not tell
// how the entry is spelled.
func overrideEntries(key registryKey, target reflect.Value) {
	if key.typ != reflect.TypeFor[map[string]string]() {
		return
	}
	// A section that is absent has no entries, and looking must not add it.
	field := target
	for name := range strings.SplitSeq(key.name, ".") {
		for field.Kind() == reflect.Pointer {
			if field.IsNil() {
				return
			}
			field = field.Elem()
		}
		field = field.FieldByName(structYAMLFields(field.Type())[name].Name)
	}
	entries, ok := field.Interface().(map[string]string)
	if !ok {
		return
	}
	for entry := range entries {
		if text := os.Getenv(envName(key.name + "." + entry)); text != "" {
			entries[entry] = text
		}
	}
}

// fieldOfKey returns the field of the struct section that key names,
// allocating the optional sections on its path.
func fieldOfKey(section reflect.Value, key string) reflect.Value {
	for name := range strings.SplitSeq(key, ".") {
		for section.Kind() == reflect.Pointer {
			if section.IsNil() {
				section.Set(reflect.New(section.Type().Elem()))
			}
			section = section.Elem()
		}
		section = section.FieldByName(structYAMLFields(section.Type())[name].Name)
	}
	return section
}

// parseKeyValue parses text, which source gave for key, into the key's type:
// a scalar as itself, a list of strings separated by commas, any other list or
// map as YAML. The error names the source and never repeats text, which may be
// a secret.
func parseKeyValue(key registryKey, text, source string) (reflect.Value, error) {
	value := reflect.New(key.typ).Elem()
	field := value
	for field.Kind() == reflect.Pointer {
		field.Set(reflect.New(field.Type().Elem()))
		field = field.Elem()
	}
	refused := func(want string) (reflect.Value, error) {
		return reflect.Value{}, &ValidationError{Field: key.name, Reason: source + " does not hold " + want}
	}
	if field.Type() == reflect.TypeFor[time.Duration]() {
		d, err := time.ParseDuration(text)
		if err != nil {
			return refused("a duration such as 30s")
		}
		field.SetInt(int64(d))
		return value, nil
	}
	switch field.Kind() {
	case reflect.String:
		field.SetString(text)
	case reflect.Bool:
		b, err := strconv.ParseBool(text)
		if err != nil {
			return refused("true or false")
		}
		field.SetBool(b)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(text, 0, field.Type().Bits())
		if err != nil {
			return refused("a whole number in range")
		}
		field.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(text, 0, field.Type().Bits())
		if err != nil {
			return refused("a whole number in range, zero or above")
		}
		field.SetUint(n)
	case reflect.Float32, reflect.Float64:
		n, err := strconv.ParseFloat(text, field.Type().Bits())
		if err != nil {
			return refused("a number")
		}
		field.SetFloat(n)
	default:
		if field.Type() == reflect.TypeFor[[]string]() {
			items := strings.Split(text, ",")
			for i := range items {
				items[i] = strings.TrimSpace(items[i])
			}
			field.Set(reflect.ValueOf(items))
			return value, nil
		}
		unknown, err := unknownValueFields(text, field.Type(), key.name, source)
		if err != nil {
			return refused("YAML")
		}
		if err := unknown.err(); err != nil {
			return reflect.Value{}, err
		}
		target := yamlTarget{ptr: field.Addr().Interface()}
		if err := gocodecyaml.New[yamlTarget]().Unmarshal([]byte(text), &target); err != nil {
			return refused("YAML of the key's type")
		}
	}
	return value, nil
}
