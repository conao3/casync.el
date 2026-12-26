# CI execution time

One measurable opportunity in .github/workflows/ci.yml. Cache the
version-specific Keg package directory across runs before lint. Both
steps already share a checkout within each matrix job.

| Emacs 30.1 VM probe | Wall seconds |
|---|---:|
| Empty .keg | 12.456746962 |
| Warm 1 | 0.252113783 |
| Warm 2 | 0.291363114 |
| Warm 3 | 0.274492888 |

I copied Keg, Makefile and casync.el to an empty temporary directory
and timed four sequential keg build processes with perf_counter_ns.
All exited zero. Keg revision 361ef1a182aaeb4bc92307870e31de0fa15ec9a0.
Cold minus median warm gives **12.18 seconds per hit** before restore
cost, or about **73.09 aggregate runner seconds** if all six jobs
behave like this VM and hit. Parallel jobs overlap. This is a proxy
for dependency installation inside lint, not a measured GitHub run.
It excludes queue wait and package-lint installation. Measure restore
and save overhead on Actions before adoption.

Key by OS, architecture, resolved Emacs build, Keg version, Keg file
and package requirements. Rotate periodically for unpinned packages.
Avoid reusing stale snapshot bytecode. Adding actions/cache would
require updating actions.lock in a later change. No workflow or lock
change is needed for this evidence.

The matrix and Nix jobs already have 10 and 30 minute limits.
No --max-jobs 1 appears. Lint compiles to a temporary file, while
test builds the persistent .elc needed by its second run. The two
test modes cover different execution paths. Nix formatting, version
checking and packaging have distinct outputs. No explicit Nix cache
step or concurrency group is present. PR-scoped cancellation can
avoid superseded runs, but without overlapping-run or Nix timing
evidence neither is counted. Preserve master runs and all versions.
