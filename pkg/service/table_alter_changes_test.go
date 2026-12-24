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

package service

import (
	"errors"
	"testing"
)

// alterTestDef returns a table with testColumns (id auto-increment, email,
// created_at) and one CHECK constraint.
func alterTestDef() *TableDef {
	return &TableDef{
		Name:          "users",
		Database:      "shop",
		Columns:       testColumns(),
		AutoIncColumn: "id",
		Checks:        []CheckDef{{Name: "email_set", Expression: "email <> ''", Enforced: true}},
	}
}

// TestApplyAlterChanges_Outcomes pins, for each ALTER action, whether it
// rewrites stored rows, whether it changes the row layout, and the
// definition it leaves.
func TestApplyAlterChanges_Outcomes(t *testing.T) {
	tests := []struct {
		name        string
		change      AlterTableChange
		wantRewrite bool
		wantLayout  bool
		check       func(t *testing.T, def *TableDef)
	}{
		{
			name:   "rename column",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: "mail"},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "mail" {
					t.Fatalf("column 1 = %q, want mail", def.Columns[1].Name)
				}
			},
		},
		{
			name:   "rename column to a case variant of itself",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: "Email"},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "Email" {
					t.Fatalf("column 1 = %q, want Email", def.Columns[1].Name)
				}
			},
		},
		{
			name:   "modify restating the column keeps its name",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "VARCHAR(255)", Comment: "contact"}},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "email" || def.Columns[1].Comment != "contact" {
					t.Fatalf("column 1 = %+v, want email with the new comment", def.Columns[1])
				}
			},
		},
		{
			name:   "modify renaming without a layout change",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Name: "contact", Type: "varchar(255)"}},
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "contact" {
					t.Fatalf("column 1 = %q, want contact", def.Columns[1].Name)
				}
			},
		},
		{
			name:        "modify changing the type",
			change:      AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "VARCHAR(512)"}},
			wantRewrite: true,
			wantLayout:  true,
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Type != "VARCHAR(512)" {
					t.Fatalf("column 1 type = %q, want VARCHAR(512)", def.Columns[1].Type)
				}
			},
		},
		{
			name:        "modify renaming and changing nullability",
			change:      AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Name: "address", Type: "VARCHAR(255)", Nullable: true}},
			wantRewrite: true,
			wantLayout:  true,
			check: func(t *testing.T, def *TableDef) {
				if def.Columns[1].Name != "address" || !def.Columns[1].Nullable {
					t.Fatalf("column 1 = %+v, want nullable address", def.Columns[1])
				}
			},
		},
		{
			name:        "drop column",
			change:      AlterTableChange{Action: AlterDropColumn, Name: "created_at"},
			wantRewrite: true,
			wantLayout:  true,
			check: func(t *testing.T, def *TableDef) {
				if len(def.Columns) != 2 {
					t.Fatalf("columns = %d, want 2", len(def.Columns))
				}
			},
		},
		{
			name:       "add column",
			change:     AlterTableChange{Action: AlterAddColumn, Column: ColumnDef{Name: "nickname", Type: "VARCHAR(64)", Nullable: true}},
			wantLayout: true,
			check: func(t *testing.T, def *TableDef) {
				if len(def.Columns) != 4 || def.Columns[3].Name != "nickname" {
					t.Fatalf("columns = %+v, want nickname appended", def.Columns)
				}
			},
		},
		{
			name:   "add check",
			change: AlterTableChange{Action: AlterAddCheck, Check: CheckDef{Name: "created_set", Expression: "created_at IS NOT NULL"}},
			check: func(t *testing.T, def *TableDef) {
				if len(def.Checks) != 2 || def.Checks[1].Name != "created_set" {
					t.Fatalf("checks = %+v, want created_set appended", def.Checks)
				}
			},
		},
		{
			name:   "drop check matches case-insensitively",
			change: AlterTableChange{Action: AlterDropCheck, Name: "EMAIL_SET"},
			check: func(t *testing.T, def *TableDef) {
				if len(def.Checks) != 0 {
					t.Fatalf("checks = %+v, want none", def.Checks)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			def := alterTestDef()
			rewrite, layout, err := applyAlterChanges(def, []AlterTableChange{tc.change})
			if err != nil {
				t.Fatalf("applyAlterChanges: %v", err)
			}
			if rewrite != tc.wantRewrite || layout != tc.wantLayout {
				t.Fatalf("rewrite, layout = %v, %v; want %v, %v", rewrite, layout, tc.wantRewrite, tc.wantLayout)
			}
			if def.AutoIncColumn != "id" {
				t.Fatalf("AutoIncColumn = %q, want id", def.AutoIncColumn)
			}
			tc.check(t, def)
		})
	}
}

// TestApplyAlterChanges_Refusals pins the typed error each invalid ALTER
// change is refused with.
func TestApplyAlterChanges_Refusals(t *testing.T) {
	tests := []struct {
		name   string
		change AlterTableChange
		want   func(error) bool
	}{
		{
			name:   "rename an unknown column",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "missing", NewName: "other"},
			want:   func(err error) bool { var e *TableColumnNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "rename onto an existing column",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: "ID"},
			want:   func(err error) bool { var e *TableDuplicateColumnError; return errors.As(err, &e) },
		},
		{
			name:   "rename to an empty name",
			change: AlterTableChange{Action: AlterRenameColumn, Name: "email", NewName: ""},
			want:   func(err error) bool { return err != nil },
		},
		{
			name:   "modify an unknown column",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "missing", Column: ColumnDef{Type: "VARCHAR(10)"}},
			want:   func(err error) bool { var e *TableColumnNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "modify onto an existing column name",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Name: "created_at", Type: "VARCHAR(255)"}},
			want:   func(err error) bool { var e *TableDuplicateColumnError; return errors.As(err, &e) },
		},
		{
			name:   "modify to an unsupported type",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "NOT_A_TYPE"}},
			want:   func(err error) bool { var e *TableUnsupportedColumnTypeError; return errors.As(err, &e) },
		},
		{
			name:   "modify into a second auto-increment column",
			change: AlterTableChange{Action: AlterModifyColumn, Name: "email", Column: ColumnDef{Type: "BIGINT UNSIGNED", AutoIncrement: true}},
			want:   func(err error) bool { var e *TableMultipleAutoIncrementError; return errors.As(err, &e) },
		},
		{
			name:   "drop an unknown column",
			change: AlterTableChange{Action: AlterDropColumn, Name: "missing"},
			want:   func(err error) bool { var e *TableColumnNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "add an existing column",
			change: AlterTableChange{Action: AlterAddColumn, Column: ColumnDef{Name: "email", Type: "VARCHAR(10)"}},
			want:   func(err error) bool { return err != nil },
		},
		{
			name:   "add a check that exists",
			change: AlterTableChange{Action: AlterAddCheck, Check: CheckDef{Name: "Email_Set", Expression: "1 = 1"}},
			want:   func(err error) bool { var e *TableCheckAlreadyExistsError; return errors.As(err, &e) },
		},
		{
			name:   "add a check without a name",
			change: AlterTableChange{Action: AlterAddCheck, Check: CheckDef{Expression: "1 = 1"}},
			want:   func(err error) bool { return err != nil },
		},
		{
			name:   "drop an unknown check",
			change: AlterTableChange{Action: AlterDropCheck, Name: "missing"},
			want:   func(err error) bool { var e *TableCheckNotFoundError; return errors.As(err, &e) },
		},
		{
			name:   "unknown action",
			change: AlterTableChange{Action: AlterAction("partition_by")},
			want:   func(err error) bool { var e *TableUnsupportedAlterActionError; return errors.As(err, &e) },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := applyAlterChanges(alterTestDef(), []AlterTableChange{tc.change})
			if !tc.want(err) {
				t.Fatalf("unexpected error %v (%T)", err, err)
			}
		})
	}
}
