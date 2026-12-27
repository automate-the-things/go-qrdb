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

package objstore

import (
	"errors"
	"strings"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// inlineCredentialValue is a recognisable value no refusal may echo.
const inlineCredentialValue = "inline-credential-value-must-not-leak"

func TestRejectCredentialSettings_RefusesACredentialSetting(t *testing.T) {
	for _, setting := range []string{"secret_key", "access_key"} {
		t.Run(setting, func(t *testing.T) {
			err := RejectCredentialSettings(map[string]string{
				"region": "us-east-1",
				setting:  inlineCredentialValue,
			})
			var settingErr *CredentialSettingError
			require.ErrorAs(t, err, &settingErr)
			assert.Equal(t, setting, settingErr.Setting)
			assert.Contains(t, err.Error(), `"`+setting+`"`)
			assert.NotContains(t, err.Error(), inlineCredentialValue)

			var cause *objcommon.CredentialSettingError
			require.True(t, errors.As(err, &cause), "the go-objstore cause must stay reachable")
			assert.Equal(t, setting, cause.Setting)
		})
	}
}

func TestRejectCredentialSettings_AcceptsSettingsWithoutACredential(t *testing.T) {
	cases := map[string]map[string]string{
		"nil":   nil,
		"empty": {},
		"plain": {"region": "us-east-1", "endpoint": "https://db.example.com"},
	}
	for name, settings := range cases {
		t.Run(name, func(t *testing.T) {
			assert.NoError(t, RejectCredentialSettings(settings))
		})
	}
}

func TestCredentialSettingError_NamesTheSettingNeverTheValue(t *testing.T) {
	cause := errors.New("cause")
	err := &CredentialSettingError{Setting: "secret_key", Err: cause}
	assert.Equal(t, `objstore: setting "secret_key" carries a credential inline; reference it by file`, err.Error())
	assert.Same(t, cause, errors.Unwrap(err))
	assert.False(t, strings.Contains(err.Error(), inlineCredentialValue))
}
