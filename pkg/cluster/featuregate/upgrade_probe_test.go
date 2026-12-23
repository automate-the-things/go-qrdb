//go:build qrdb_upgrade_probe

package featuregate

// A qrdb_upgrade_probe build supports UpgradeProbe after every feature of
// every build, in the file-name order of the tagged files (TestSupported).
func init() {
	testTaggedFeatures = append(testTaggedFeatures, UpgradeProbe)
}
