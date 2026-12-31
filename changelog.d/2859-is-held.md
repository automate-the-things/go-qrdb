Added:

- **Whether a target is held, and by which sources (#2859).** Each member answers from its own copy of the hold records: a target is active only while no hold on it stands, and the answer names every source that holds it. The answer is cached, and the cache follows the store, so a hold placed or lifted on another member takes effect once this member has applied it. Holds are listed per target and per source. A record that cannot be read is reported as an error, not as no hold. Nothing asks the question yet.
