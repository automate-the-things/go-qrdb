Added:

- **The time grid and the run records of a backup schedule (#3120).** The new
  package `pkg/backupschedule` computes when a schedule is due from its time
  of day and its interval alone, so every member of a cluster computes the
  same times, and keeps one replicated record per scheduled run, which only
  one member can create. Nothing runs on a schedule yet: the settings and the
  scheduler follow.
