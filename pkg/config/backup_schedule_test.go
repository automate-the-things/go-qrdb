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
	"reflect"
	"strings"
	"testing"
	"time"
)

// scheduleYAML is a configuration with a destination and one schedule,
// "nightly", that carries the given extra lines.
func scheduleYAML(lines ...string) string {
	return scheduleEntryYAML(append([]string{"name: nightly", "every: 24h"}, lines...)...)
}

// scheduleEntryYAML is a configuration with a destination and one schedule
// made of the given lines alone.
func scheduleEntryYAML(lines ...string) string {
	return "backup:\n  destination:\n    provider: local\n  schedules:\n    - " + strings.Join(lines, "\n      ") + "\n"
}

func restoreTestYAML(line string) string {
	return "raft:\n  data_dir: /var/lib/qrdb/node1\nbackup:\n  restore_test:\n    " + line + "\n"
}

// wantFieldError requires err to be a ValidationError on field.
func wantFieldError(t *testing.T, err error, field string) *ValidationError {
	t.Helper()
	var ve *ValidationError
	if !errors.As(err, &ve) || ve.Field != field {
		t.Fatalf("got %v, want a ValidationError on %s", err, field)
	}
	return ve
}

func TestBackupSchedules_Validate(t *testing.T) {
	const entry = "backup.schedules[nightly]."
	for _, tc := range []struct {
		name  string
		yaml  string
		field string
	}{
		{"name missing", scheduleEntryYAML("every: 24h"), "backup.schedules[].name"},
		{"name in upper case", scheduleEntryYAML("name: Nightly", "every: 24h"), "backup.schedules[].name"},
		{"name starts with a hyphen", scheduleEntryYAML("name: -nightly", "every: 24h"), "backup.schedules[].name"},
		{"name with a slash", scheduleEntryYAML("name: a/b", "every: 24h"), "backup.schedules[].name"},
		{"name of 64 characters", scheduleEntryYAML("name: "+strings.Repeat("a", 64), "every: 24h"), "backup.schedules[].name"},
		{"name used twice", scheduleYAML() + "    - name: nightly\n      every: 1h\n", entry + "name"},
		{"every missing", scheduleEntryYAML("name: nightly"), entry + "every"},
		{"every unparsable", scheduleEntryYAML("name: nightly", "every: daily"), entry + "every"},
		{"every without a unit", scheduleEntryYAML("name: nightly", "every: 3600"), entry + "every"},
		{"every under 10s", scheduleEntryYAML("name: nightly", "every: 9s"), entry + "every"},
		{"every negative", scheduleEntryYAML("name: nightly", "every: -24h"), entry + "every"},
		{"at out of range", scheduleYAML(`at: "24:00"`), entry + "at"},
		{"at with one hour digit", scheduleYAML(`at: "2:30"`), entry + "at"},
		{"at with seconds", scheduleYAML(`at: "02:30:00"`), entry + "at"},
		{"at not a time", scheduleYAML("at: noon"), entry + "at"},
		{"shard repeated", scheduleYAML("shards: [1, 1000, 1]"), entry + "shards"},
		{"shard zero", scheduleYAML("shards: [0]"), entry + "shards"},
		{"shard negative", scheduleYAML("shards: [-1]"), entry + "shards"},
		{"verify_every unparsable", scheduleYAML("verify_every: weekly"), entry + "verify_every"},
		{"verify_every under every", scheduleYAML("verify_every: 23h"), entry + "verify_every"},
		{"keep_last negative", scheduleYAML("keep_last: -1"), entry + "keep_last"},
		{"keep_for unparsable", scheduleYAML("keep_for: 30d"), entry + "keep_for"},
		{"keep_for under every", scheduleYAML("keep_for: 1h"), entry + "keep_for"},
		{"restore_test_every unparsable", scheduleYAML("restore_test_every: weekly"), entry + "restore_test_every"},
		{"restore_test_every zero", scheduleYAML("restore_test_every: 0s"), entry + "restore_test_every"},
		{"restore_test_every under every", scheduleYAML("restore_test_every: 1h"), entry + "restore_test_every"},
		{"dir relative", restoreTestYAML("dir: scratch"), "backup.restore_test.dir"},
		{"dir is the data directory", restoreTestYAML("dir: /var/lib/qrdb/node1/"), "backup.restore_test.dir"},
		{"dir is a parent of the data directory", restoreTestYAML("dir: /var/lib"), "backup.restore_test.dir"},
		{"dir is the root", restoreTestYAML("dir: /"), "backup.restore_test.dir"},
		{"max_bytes negative", restoreTestYAML("max_bytes: -1"), "backup.restore_test.max_bytes"},
		{"timeout unparsable", restoreTestYAML("timeout: soon"), "backup.restore_test.timeout"},
		{"timeout zero", restoreTestYAML("timeout: 0s"), "backup.restore_test.timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeBackupYAML(t, tc.yaml))
			wantFieldError(t, err, tc.field)
		})
	}

	t.Run("dir is a parent of a relative data directory", func(t *testing.T) {
		t.Chdir(t.TempDir())
		cfg := validConfig()
		cfg.Raft.DataDir = "./data"
		cfg.Backup.RestoreTest.Dir = "/"
		wantFieldError(t, cfg.Validate(), "backup.restore_test.dir")
	})

	t.Run("every key valid", func(t *testing.T) {
		cfg, err := Load(writeBackupYAML(t, "raft:\n  data_dir: /var/lib/qrdb/node1\n"+
			scheduleYAML("at: 02:30", "shards: [1, 1000]", "key_provider: software", "key_ref: backup-key",
				"verify_every: 168h", "keep_last: 7", "keep_for: 720h", "restore_test_every: 24h")+
			"    - name: 0-hourly\n      every: 10s\n"+
			"  restore_test:\n    dir: /var/lib/qrdb/node1/scratch\n    max_bytes: 1048576\n    timeout: 30m\n"))
		if err != nil {
			t.Fatalf("Load() = %v", err)
		}
		want := []BackupScheduleConfig{{
			Name: "nightly", Every: "24h", At: "02:30", Shards: []uint64{1, 1000},
			KeyProvider: "software", KeyRef: "backup-key",
			VerifyEvery: "168h", KeepLast: 7, KeepFor: "720h", RestoreTestEvery: "24h",
		}, {Name: "0-hourly", Every: "10s"}}
		if !reflect.DeepEqual(cfg.Backup.Schedules, want) {
			t.Fatalf("Schedules = %+v, want %+v", cfg.Backup.Schedules, want)
		}
		wantTest := BackupRestoreTestConfig{Dir: "/var/lib/qrdb/node1/scratch", MaxBytes: 1 << 20, Timeout: "30m"}
		if cfg.Backup.RestoreTest != wantTest {
			t.Fatalf("RestoreTest = %+v, want %+v", cfg.Backup.RestoreTest, wantTest)
		}
		sc := cfg.Backup.Schedules[0]
		wantDuration(t, "EveryDuration", sc.EveryDuration, 24*time.Hour)
		wantDuration(t, "AtDuration", sc.AtDuration, 2*time.Hour+30*time.Minute)
		wantDuration(t, "VerifyEveryDuration", sc.VerifyEveryDuration, 168*time.Hour)
		wantDuration(t, "KeepForDuration", sc.KeepForDuration, 720*time.Hour)
		wantDuration(t, "RestoreTestEveryDuration", sc.RestoreTestEveryDuration, 24*time.Hour)
		wantDuration(t, "TimeoutDuration", cfg.Backup.RestoreTest.TimeoutDuration, 30*time.Minute)
	})

	t.Run("a duration bounded by a wrong every names every", func(t *testing.T) {
		_, err := BackupScheduleConfig{Name: "nightly", Every: "daily", KeepFor: "720h"}.KeepForDuration()
		wantFieldError(t, err, entry+"every")
	})
}

func wantDuration(t *testing.T, name string, get func() (time.Duration, error), want time.Duration) {
	t.Helper()
	if got, err := get(); err != nil || got != want {
		t.Errorf("%s() = %v, %v, want %v", name, got, err, want)
	}
}

func TestBackupSchedules_Defaults(t *testing.T) {
	cfg, err := Load(writeBackupYAML(t, "storage:\n  backend: memory\n"))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if len(cfg.Backup.Schedules) != 0 {
		t.Errorf("Schedules = %+v, want none", cfg.Backup.Schedules)
	}
	if want := (BackupRestoreTestConfig{Timeout: "1h"}); cfg.Backup.RestoreTest != want {
		t.Errorf("RestoreTest = %+v, want %+v", cfg.Backup.RestoreTest, want)
	}
	wantDuration(t, "TimeoutDuration of the zero value", BackupRestoreTestConfig{}.TimeoutDuration, time.Hour)

	cfg, err = Load(writeBackupYAML(t, scheduleYAML()))
	if err != nil {
		t.Fatalf("Load() = %v, want a schedule of only name and every accepted", err)
	}
	sc := cfg.Backup.Schedules[0]
	if want := (BackupScheduleConfig{Name: "nightly", Every: "24h"}); !reflect.DeepEqual(sc, want) {
		t.Errorf("schedule = %+v, want %+v", sc, want)
	}
	wantDuration(t, "AtDuration", sc.AtDuration, 0)
	wantDuration(t, "VerifyEveryDuration", sc.VerifyEveryDuration, 0)
	wantDuration(t, "KeepForDuration", sc.KeepForDuration, 0)
	wantDuration(t, "RestoreTestEveryDuration", sc.RestoreTestEveryDuration, 0)

	// The restore test's keys are known without the file naming them, so the
	// environment reaches each.
	t.Setenv("QRDB_BACKUP_RESTORE_TEST_DIR", "/srv/scratch")
	t.Setenv("QRDB_BACKUP_RESTORE_TEST_MAX_BYTES", "4096")
	t.Setenv("QRDB_BACKUP_RESTORE_TEST_TIMEOUT", "5m")
	cfg, err = Load(writeBackupYAML(t, "storage:\n  backend: memory\n"))
	if err != nil {
		t.Fatalf("Load() with the environment = %v", err)
	}
	if want := (BackupRestoreTestConfig{Dir: "/srv/scratch", MaxBytes: 4096, Timeout: "5m"}); cfg.Backup.RestoreTest != want {
		t.Errorf("RestoreTest from the environment = %+v, want %+v", cfg.Backup.RestoreTest, want)
	}
}

func TestBackupSchedules_RequireDestination(t *testing.T) {
	_, err := Load(writeBackupYAML(t, "backup:\n  schedules:\n    - name: nightly\n      every: 24h\n"))
	if ve := wantFieldError(t, err, "backup.schedules"); !strings.Contains(ve.Reason, "backup.destination") {
		t.Errorf("Reason %q must name backup.destination", ve.Reason)
	}
}

func TestBackupSchedules_Capabilities(t *testing.T) {
	scheduled := func(cfg *Config, shards ...uint64) *Config {
		cfg.Backup = BackupConfig{
			Destination: &ObjstoreConfig{Provider: "local"},
			Schedules:   []BackupScheduleConfig{{Name: "nightly", Every: "24h", Shards: shards}},
		}
		return cfg
	}
	for _, tc := range []struct {
		name   string
		cfg    *Config
		mut    func(*Config)
		field  string
		reason string
	}{
		{name: "raft", cfg: scheduled(validConfig(), 1)},
		{name: "standalone without a schedule", cfg: standaloneConfig()},
		{name: "standalone", cfg: scheduled(standaloneConfig()), field: "backup.schedules", reason: "mode: raft"},
		{name: "standalone with shards", cfg: scheduled(standaloneConfig(), 1), field: "backup.schedules[nightly].shards", reason: "mode: raft"},
		{name: "lease off", cfg: scheduled(validConfig()), mut: func(c *Config) { c.Lease.Enabled = BoolPtr(false) }, field: "backup.schedules", reason: "lease.enabled"},
		{name: "watch off", cfg: scheduled(validConfig()), mut: func(c *Config) { c.Watch.Enabled = BoolPtr(false) }, field: "backup.schedules", reason: "watch.enabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mut != nil {
				tc.mut(tc.cfg)
			}
			if err := tc.cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil: the refusal is ValidateCapabilities'", err)
			}
			err := tc.cfg.ValidateCapabilities()
			if tc.field == "" {
				if err != nil {
					t.Fatalf("ValidateCapabilities() = %v, want nil", err)
				}
				return
			}
			if ve := wantFieldError(t, err, tc.field); !strings.Contains(ve.Reason, tc.reason) {
				t.Errorf("Reason %q must name %s", ve.Reason, tc.reason)
			}
		})
	}
}

// TestBackupSchedules_NoAlgorithmKey pins that a schedule cannot choose an
// algorithm, a compression or plaintext.
func TestBackupSchedules_NoAlgorithmKey(t *testing.T) {
	for _, key := range []string{"encryption", "compression", "algorithm"} {
		t.Run(key, func(t *testing.T) {
			_, err := Load(writeBackupYAML(t, scheduleYAML(key+": none")))
			var unknown *UnknownFieldError
			if !errors.As(err, &unknown) || unknown.Path != "backup.schedules[0]."+key {
				t.Fatalf("Load() = %v, want an UnknownFieldError on backup.schedules[0].%s", err, key)
			}
		})
	}
}
