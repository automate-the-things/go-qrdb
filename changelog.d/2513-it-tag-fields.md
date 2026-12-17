Fixed:

- **The integration image's name hashes each build argument as its own field (#2513).**
  Moving a tag between `IT_TAGS` and `IT_HARNESS_TAGS` now names a new image,
  so `docker-build-it` no longer reuses an image built with the tag on the
  other list.
