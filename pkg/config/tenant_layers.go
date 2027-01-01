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
	"reflect"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// layerDefaultsFile holds the defaults of the layers above go-qrdb, the plans
// and the plan bounds as the YAML file has them.
type layerDefaultsFile struct {
	Tenant struct {
		DefaultQuotas struct {
			Layers map[string]int64 `yaml:"layers"`
		} `yaml:"default_quotas"`
		DefaultEntitlements struct {
			Layers map[string]quota.EntitlementValue `yaml:"layers"`
		} `yaml:"default_entitlements"`
		Plans      quota.Catalogue `yaml:"plans"`
		PlanBounds *quota.Bounds   `yaml:"plan_bounds"`
	} `yaml:"tenant"`
}

// readLayerDefaults sets the two layers maps of cfg's tenant defaults, and its
// plans and plan bounds, which hold such maps, from the YAML file. Viper reads a
// dot in a key as a path and lowercases the key, and the name of a layer's
// dimension holds a dot: "quicbaas.units" is one key.
func readLayerDefaults(cfg *Config, data []byte) error {
	var file layerDefaultsFile
	if err := gocodecyaml.New[layerDefaultsFile]().Unmarshal(data, &file); err != nil {
		return err
	}
	cfg.Tenant.DefaultQuotas.Layers = file.Tenant.DefaultQuotas.Layers
	cfg.Tenant.DefaultEntitlements.Layers = file.Tenant.DefaultEntitlements.Layers
	cfg.Tenant.Plans = file.Tenant.Plans
	cfg.Tenant.PlanBounds = file.Tenant.PlanBounds
	return nil
}

// skipLayerDefaults is the decode hook that leaves the two layers maps, the
// plans and the maps of the plan bounds to readLayerDefaults. They are the only
// keys of their types.
func skipLayerDefaults(_, to reflect.Type, data any) (any, error) {
	switch to {
	case reflect.TypeFor[map[string]int64](), reflect.TypeFor[map[string]quota.EntitlementValue]():
		return map[string]any{}, nil
	case reflect.TypeFor[quota.Catalogue]():
		return []any{}, nil
	}
	return data, nil
}
