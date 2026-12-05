package pebble

// Admit exposes admit to the external tests that drive a real seal barrier
// (package pebble_test, which imports pkg/atrest and pkg/seal).
func (s *PebbleStorage) Admit() (*Admission, error) {
	return s.admit()
}
