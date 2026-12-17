Security:

- The toolchain and dev images build trivy from source at its pinned version with the image's Go and x/net v0.65.0, instead of copying the official release binary, whose Go and x/net carry fixed HIGH CVEs; gosec and buf build against x/net v0.65.0 too, and a bare `docker compose build` no longer needs `TRIVY_IMAGE` (#2556).
