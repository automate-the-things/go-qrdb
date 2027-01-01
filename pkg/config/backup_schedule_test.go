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

	"github.com/jeremyhahn/go-qrdb/internal/cronexpr"
)

const (
	scheduleDestination = "  destination:\n    provider: local\n    settings:\n      path: /var/backups/qrdb\n"
	scheduleRequired    = "    - name: nightly\n      schedule: \"30 2 * * *\"\n      key_ref: backup-2026\n"
)

// scheduleYAML is a configuration with a destination and the schedule list
// entries in list.
func scheduleYAML(list string) string {
	return "backup:\n" + scheduleDestination + "  schedules:\n" + list
}

func TestBackupSchedules_Validate(t *testing.T) {
	entry := func(name, schedule, keyRef, more string) string {
		return "    - name: " + name + "\n      schedule: " + schedule + "\n      key_ref: " + keyRef + "\n" + more
	}
	const daily = `"30 2 * * *"`

	tests := []struct {
		name string
		yaml string
		// field is the field the refusal names, empty for an accepted file.
		field string
		// unknown marks a key this release does not read.
		unknown bool
	}{
		{name: "key_dir", yaml: "backup:\n  key_dir: /etc/qrdb/backup-keys\n"},

		{name: "schedules with the required keys", yaml: scheduleYAML(scheduleRequired)},
		{name: "two schedules", yaml: scheduleYAML(scheduleRequired + entry("weekly", `"0 3 * * 0"`, "k", ""))},
		{name: "schedules empty", yaml: "backup:\n  schedules: []\n"},

		{name: "name missing", yaml: scheduleYAML("    - schedule: " + daily + "\n      key_ref: k\n"), field: "backup.schedules[0].name"},
		{name: "name of 63 characters", yaml: scheduleYAML(entry(strings.Repeat("a", 63), daily, "k", ""))},
		{name: "name of 64 characters", yaml: scheduleYAML(entry(strings.Repeat("a", 64), daily, "k", "")), field: "backup.schedules[0].name"},
		{name: "name in upper case", yaml: scheduleYAML(entry("Nightly", daily, "k", "")), field: "backup.schedules[0].name"},
		{name: "name starts with a hyphen", yaml: scheduleYAML(entry(`"-nightly"`, daily, "k", "")), field: "backup.schedules[0].name"},
		{name: "name with a path separator", yaml: scheduleYAML(entry("a/b", daily, "k", "")), field: "backup.schedules[0].name"},
		{name: "name with a line ending", yaml: scheduleYAML(entry(`"nightly\n"`, daily, "k", "")), field: "backup.schedules[0].name"},
		{name: "name used twice", yaml: scheduleYAML(scheduleRequired + scheduleRequired), field: "backup.schedules[1].name"},

		{name: "schedule missing", yaml: scheduleYAML("    - name: nightly\n      key_ref: k\n"), field: "backup.schedules[0].schedule"},
		{name: "schedule with a step", yaml: scheduleYAML(entry("nightly", `"0 */6 * * *"`, "k", ""))},
		{name: "schedule of four fields", yaml: scheduleYAML(entry("nightly", `"30 2 * *"`, "k", "")), field: "backup.schedules[0].schedule"},
		{name: "schedule out of range", yaml: scheduleYAML(entry("nightly", `"60 2 * * *"`, "k", "")), field: "backup.schedules[0].schedule"},
		{name: "schedule descriptor", yaml: scheduleYAML(entry("nightly", `"@daily"`, "k", "")), field: "backup.schedules[0].schedule"},
		{name: "schedule time zone", yaml: scheduleYAML(entry("nightly", `"CRON_TZ=Europe/Paris 30 2 * * *"`, "k", "")), field: "backup.schedules[0].schedule"},
		{name: "schedule never due", yaml: scheduleYAML(entry("nightly", `"0 0 30 2 *"`, "k", "")), field: "backup.schedules[0].schedule"},

		{name: "shards", yaml: scheduleYAML(entry("nightly", daily, "k", "      shards: [1, 2]\n"))},
		{name: "shards twice", yaml: scheduleYAML(entry("nightly", daily, "k", "      shards: [1, 2, 1]\n")), field: "backup.schedules[0].shards"},
		{name: "shards on a standalone node", yaml: "mode: standalone\n" + scheduleYAML(entry("nightly", daily, "k", "      shards: [1]\n")), field: "backup.schedules[0].shards"},

		{name: "tenants", yaml: scheduleYAML(entry("nightly", daily, "k", "      tenants: [acme]\n")), field: "backup.schedules[0].tenants", unknown: true},
		{name: "databases", yaml: scheduleYAML(entry("nightly", daily, "k", "      databases: [orders]\n")), field: "backup.schedules[0].databases", unknown: true},

		{name: "key_provider", yaml: scheduleYAML(entry("nightly", daily, "k", "      key_provider: vault\n"))},

		{name: "key_ref missing", yaml: scheduleYAML("    - name: nightly\n      schedule: " + daily + "\n"), field: "backup.schedules[0].key_ref"},
		{name: "key_ref blank", yaml: scheduleYAML(entry("nightly", daily, `"  "`, "")), field: "backup.schedules[0].key_ref"},

		{name: "timeout", yaml: scheduleYAML(entry("nightly", daily, "k", "      timeout: 90m\n"))},
		{name: "timeout zero", yaml: scheduleYAML(entry("nightly", daily, "k", "      timeout: 0s\n")), field: "backup.schedules[0].timeout"},
		{name: "timeout negative", yaml: scheduleYAML(entry("nightly", daily, "k", "      timeout: -1h\n")), field: "backup.schedules[0].timeout"},
		{name: "timeout not a duration", yaml: scheduleYAML(entry("nightly", daily, "k", "      timeout: soon\n")), field: "backup.schedules[0].timeout"},

		{name: "verify_schedule", yaml: scheduleYAML(entry("nightly", daily, "k", "      verify_schedule: \"0 4 * * 0\"\n"))},
		{name: "verify_schedule of four fields", yaml: scheduleYAML(entry("nightly", daily, "k", "      verify_schedule: \"0 4 * *\"\n")), field: "backup.schedules[0].verify_schedule"},
		{name: "verify_schedule never due", yaml: scheduleYAML(entry("nightly", daily, "k", "      verify_schedule: \"0 0 31 4 *\"\n")), field: "backup.schedules[0].verify_schedule"},

		{name: "keep_last", yaml: scheduleYAML(entry("nightly", daily, "k", "      keep_last: 7\n")), field: "backup.schedules[0].keep_last", unknown: true},
		{name: "keep_for", yaml: scheduleYAML(entry("nightly", daily, "k", "      keep_for: 720h\n")), field: "backup.schedules[0].keep_for", unknown: true},
		{name: "restore_test_schedule", yaml: scheduleYAML(entry("nightly", daily, "k", "      restore_test_schedule: \"0 5 * * 0\"\n")), field: "backup.schedules[0].restore_test_schedule", unknown: true},
		{name: "restore_test", yaml: "backup:\n  restore_test:\n    dir: /var/tmp/qrdb\n", field: "backup.restore_test", unknown: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(writeBackupYAML(t, tt.yaml))
			switch {
			case tt.field == "":
				if err != nil {
					t.Fatalf("Load() = %v, want the file accepted", err)
				}
			case tt.unknown:
				var ue *UnknownFieldError
				if !errors.As(err, &ue) || !strings.Contains(err.Error(), tt.field) {
					t.Fatalf("Load() = %v, want an UnknownFieldError on %s", err, tt.field)
				}
			default:
				var ve *ValidationError
				if !errors.As(err, &ve) || ve.Field != tt.field {
					t.Fatalf("Load() = %v, want a ValidationError on %s", err, tt.field)
				}
			}
		})
	}
}

// A refused schedule keeps the reader's own error, so a caller can tell a
// malformed expression from one that never comes due.
func TestBackupSchedules_KeepTheScheduleError(t *testing.T) {
	_, err := Load(writeBackupYAML(t, scheduleYAML("    - name: a\n      schedule: \"0 0 30 2 *\"\n      key_ref: k\n")))
	var never *cronexpr.NeverDueError
	if !errors.As(err, &never) {
		t.Fatalf("Load() = %v, want a NeverDueError", err)
	}
	_, err = Load(writeBackupYAML(t, scheduleYAML("    - name: a\n      schedule: \"0 0\"\n      key_ref: k\n")))
	var syntax *cronexpr.SyntaxError
	if !errors.As(err, &syntax) {
		t.Fatalf("Load() = %v, want a SyntaxError", err)
	}
}

func TestBackupSchedules_Defaults(t *testing.T) {
	if b := DefaultConfig().Backup; b.KeyDir != "" || len(b.Schedules) != 0 {
		t.Fatalf("DefaultConfig().Backup = %+v, want no key directory and no schedule", b)
	}
	cfg, err := Load(writeBackupYAML(t, scheduleYAML(scheduleRequired)))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	want := []BackupScheduleConfig{{Name: "nightly", Schedule: "30 2 * * *", KeyRef: "backup-2026"}}
	if !reflect.DeepEqual(cfg.Backup.Schedules, want) {
		t.Fatalf("Backup.Schedules = %+v, want %+v", cfg.Backup.Schedules, want)
	}
	d, err := cfg.Backup.Schedules[0].timeout("backup.schedules[0]")
	if err != nil || d != 24*time.Hour {
		t.Fatalf("timeout() = %v, %v, want 24h", d, err)
	}

	cfg, err = Load(writeBackupYAML(t, "backup:\n  key_dir: /etc/qrdb/backup-keys\n"+scheduleDestination+"  schedules:\n"+scheduleRequired+
		"      shards: [3, 1]\n      key_provider: vault\n      timeout: 90m\n      verify_schedule: \"0 4 * * 0\"\n"))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.Backup.KeyDir != "/etc/qrdb/backup-keys" {
		t.Fatalf("Backup.KeyDir = %q, want /etc/qrdb/backup-keys", cfg.Backup.KeyDir)
	}
	want = []BackupScheduleConfig{{
		Name: "nightly", Schedule: "30 2 * * *", Shards: []uint64{3, 1}, KeyProvider: "vault",
		KeyRef: "backup-2026", Timeout: "90m", VerifySchedule: "0 4 * * 0",
	}}
	if !reflect.DeepEqual(cfg.Backup.Schedules, want) {
		t.Fatalf("Backup.Schedules = %+v, want %+v", cfg.Backup.Schedules, want)
	}
	if d, err = cfg.Backup.Schedules[0].timeout("backup.schedules[0]"); err != nil || d != 90*time.Minute {
		t.Fatalf("timeout() = %v, %v, want 90m", d, err)
	}
}

func TestBackupSchedules_RequireDestination(t *testing.T) {
	for name, destination := range map[string]string{
		"unset":  "",
		"memory": "  destination:\n    provider: memory\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeBackupYAML(t, "backup:\n"+destination+"  schedules:\n"+scheduleRequired))
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != "backup.schedules" {
				t.Fatalf("Load() = %v, want a ValidationError on backup.schedules", err)
			}
			if !strings.Contains(ve.Reason, "backup.destination") {
				t.Fatalf("Reason = %q, want it to name backup.destination", ve.Reason)
			}
		})
	}
}

func TestBackupSchedules_Capabilities(t *testing.T) {
	reasons := map[string]string{}
	for _, mode := range []string{"standalone", "raft"} {
		cfg, err := Load(writeBackupYAML(t, "mode: "+mode+"\n"+scheduleYAML(scheduleRequired)))
		if err != nil {
			t.Fatalf("mode %s: Load() = %v", mode, err)
		}
		var ve *ValidationError
		if err = cfg.ValidateCapabilities(); !errors.As(err, &ve) || ve.Field != "backup.schedules" {
			t.Fatalf("mode %s: ValidateCapabilities() = %v, want a ValidationError on backup.schedules", mode, err)
		}
		reasons[mode] = ve.Reason

		cfg.Backup.Schedules = nil
		if err = cfg.ValidateCapabilities(); err != nil {
			t.Fatalf("mode %s: ValidateCapabilities() without a schedule = %v", mode, err)
		}
	}
	if !strings.Contains(reasons["standalone"], "requires mode: raft") {
		t.Fatalf("standalone reason = %q, want the mode it requires", reasons["standalone"])
	}
	if strings.Contains(reasons["raft"], "requires mode") {
		t.Fatalf("raft reason = %q, want a reason other than the mode", reasons["raft"])
	}
}

// A configuration built in code never passes Validate, so the capability
// check names a wrong schedule field itself.
func TestBackupSchedules_CapabilitiesNameAWrongField(t *testing.T) {
	cfg := &Config{Backup: BackupConfig{
		Destination: &ObjstoreConfig{Provider: "local"},
		Schedules:   []BackupScheduleConfig{{Name: "nightly", Schedule: "bad", KeyRef: "k"}},
	}}
	var ve *ValidationError
	if err := cfg.ValidateCapabilities(); !errors.As(err, &ve) || ve.Field != "backup.schedules[0].schedule" {
		t.Fatalf("ValidateCapabilities() = %v, want a ValidationError on backup.schedules[0].schedule", err)
	}
}

func TestBackupSchedules_NoAlgorithmKey(t *testing.T) {
	for _, key := range []string{"algorithm", "cipher", "encryption", "compression", "plaintext", "unencrypted"} {
		for at, body := range map[string]string{
			"backup." + key:              "backup:\n  " + key + ": none\n",
			"backup.schedules[0]." + key: scheduleYAML(scheduleRequired + "      " + key + ": none\n"),
		} {
			_, err := Load(writeBackupYAML(t, body))
			var ue *UnknownFieldError
			if !errors.As(err, &ue) || !strings.Contains(err.Error(), at) {
				t.Errorf("%s: Load() = %v, want an UnknownFieldError", at, err)
			}
		}
	}
}

func TestBackupKeyDir_FromEnvironment(t *testing.T) {
	t.Setenv("QRDB_BACKUP_KEY_DIR", "/run/qrdb/backup-keys")
	cfg, err := Load(writeBackupYAML(t, "backup:\n  key_dir: /etc/qrdb/backup-keys\n"))
	if err != nil {
		t.Fatalf("Load() = %v", err)
	}
	if cfg.Backup.KeyDir != "/run/qrdb/backup-keys" {
		t.Fatalf("Backup.KeyDir = %q, want the environment's /run/qrdb/backup-keys", cfg.Backup.KeyDir)
	}
}

// Two spellings of one destination setting would leave one value unread, so
// the file is refused by the key it repeats.
func TestBackupDestination_RefusesASettingSpelledTwice(t *testing.T) {
	_, err := Load(writeBackupYAML(t, "backup:\n  destination:\n    provider: s3\n    settings:\n      bucket: b\n      forcePathStyle: \"true\"\n      forcepathstyle: \"false\"\n"))
	if err == nil {
		t.Fatal("Load() accepted a setting spelled twice")
	}
	for _, part := range []string{"backup.destination.settings", "forcePathStyle", "forcepathstyle"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("Load() = %v, want it to name %s", err, part)
		}
	}
}
