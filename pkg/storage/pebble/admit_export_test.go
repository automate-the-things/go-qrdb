package pebble

// AdmitForTest lets the package's external tests admit work on s, as the
// store's own callers (an MVCC publish, a recovery) do.
func (s *PebbleStorage) AdmitForTest() (*Admission, error) { return s.admit() }
