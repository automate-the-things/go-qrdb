Fixed:

- **Tests and build tools reach files, commands and random data in ways gosec accepts (#3824).** Tests open the paths they work on below an `os.Root`, hold a changed file mode only while they need it, start a fixed program with the arguments they choose, and draw repeatable vectors from a seeded ChaCha8 stream; the helpers are `pkg/testutil/testfs`, `command` and `seeded`. `scripts/itdeps` writes its package through an `os.Root` on the output directory.
