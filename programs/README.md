# Reviewed Program Releases (`program.run@1`)

Each subdirectory under `programs/<release>/` holds a reviewed, hash-locked standalone program release:

- `release.json`: pinned source repository URL and commit SHA, Python version, package indexes, release-owned files, per-target lockfiles, model file identities (path, bytes, SHA-256, pinned URL), entry definitions, and resource declarations.
- `entry.py` (or the entrypoint named in `release.json`): release-owned entry script invoked with `<job.json>`.
- `patches/*.patch`: optional patches applied to the pinned source checkout.
- `lock-<target>.txt`: hashed dependency lockfile generated with `uv pip compile --generate-hashes` for each supported target (`windows-x86_64`, `linux-x86_64`).
- `reviews/<identity>.json`: review approval record matching the SHA-256 identity of `release.json` and all files it references.
- `measurements.jsonl`: recorded smoke and run measurements by release identity and pool kind.

See [docs/PROGRAMS.md](../docs/PROGRAMS.md) for the release workflow and verification commands.
