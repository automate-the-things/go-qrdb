Fixed:

- **The integration image's name hashes the tag set its build uses (#2471).**
  `IT_TAG` now hashes `IT_TAGS`, the value `docker-build-it` passes as
  `--build-arg IT_TAGS`, instead of `INT_FEATURE_TAGS`. A command-line
  `IT_TAGS` override names a new image, so `docker-build-it` no longer reuses
  an image built for another tag set.
