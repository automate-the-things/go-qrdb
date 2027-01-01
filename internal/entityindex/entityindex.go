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

// Package entityindex holds the rule that names an entity type's secondary
// indexes, for the packages inside this module that must agree on it: the
// DAO, which registers the indexes, and the SQL entity tables, which look
// them up. Being internal, the rule is not part of either package's public
// API.
package entityindex

// Name returns the storage name of the index of the entity type's Go struct
// field: "{database}.{entityType}.{field}" when the DAO has a database
// namespace, "{entityType}.{field}" when it has none.
func Name(database, entityType, field string) string {
	if database != "" {
		return database + "." + entityType + "." + field
	}
	return entityType + "." + field
}
