# FCN: rules for agents

This Mac also runs a production Minecraft server. Filling the disk takes
macOS and that server down with it (it happened on 2026-12-05). Follow
[DEV_SAFETY.md](DEV_SAFETY.md):

- Run `scripts/check-disk.sh` before and after any build, test or benchmark.
- Run builds, tests and benchmarks through `scripts/safe-test.sh --class <class> -- <command>`
  (`full` needs 10 GiB free, `light` 5, `verify` 3). Below 2 GiB: stop and report.
- Never run `go clean -cache` or delete anything outside `.tmp/safe-run.*`
  without the user's approval. Never touch the production server (it lives
  outside this repository): no start, stop, restart, repair or deletion.
- Keep scratch files small and inside the session scratchpad or `.tmp/`.
