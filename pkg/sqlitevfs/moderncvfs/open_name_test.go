package moderncvfs

import "testing"

func TestOpenName_StripsOnlyTheFullPathnameSuffix(t *testing.T) {
	for full, want := range map[string]string{
		"db" + openSuffix + "7":                     "db",
		"db" + openSuffix + "1" + openSuffix + "42": "db" + openSuffix + "1",
		"db":                    "db",
		"db" + openSuffix + "x": "db" + openSuffix + "x",
	} {
		if got := openName(full); got != want {
			t.Errorf("openName(%q) = %q, want %q", full, got, want)
		}
	}
}
