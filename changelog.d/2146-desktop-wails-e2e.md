Changed:

- A real desktop Playwright tier (#1888): `make test-e2e-desktop` (CI job `test-e2e-desktop`) runs `wails dev` on :34115 under Xvfb against a fresh embedded pebble server, and `e2e/desktop/` drives the real Go bindings: the Metrics page lists, filters and charts the embedded registry's families. The mocked desktop tier stays.
