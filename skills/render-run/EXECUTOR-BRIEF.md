# Executor brief for a sealed render (fill fields; paste closing block unchanged; add no other prose)

- Bundle: `<absolute path to recipes/<name>-v<N>.lock.json>`
- Expected SHA-256: `<hash copied from RECORD.md, not from the bundle>`
- Project root: `<absolute path>`
- Authorization: `RECORD.md#<entry>` (quote the entry's exact values or enumeration)
- Objective: <one sentence of intent; no settings>
- Output folder: `<absolute path inside project root>`
- Receipt: `<absolute path inside project root, must not exist yet>`
- Acceptance checks: <numeric or explicit checks only>
- Stop conditions: <what ends the run early>
- Supersedes: <previous brief path, or none>

## Closing block (verbatim)

You are an executor under the render-run skill. Before anything else run
`python3 -B ~/.claude/skills/render-run/check.py verify <bundle> --sha256 <hash>`.
You may change nothing in the contract: no seed, pool, machine, model, prompt, step,
resolution, sampler, mode or default. You may not author a new version, edit the draft
or lock, pick a "closest" alternative, or lower a setting. If verify fails, a setting is
unavailable, the adapter is missing, or the queue rejects the spec, stop and report the
exact field or error. Do not submit anything else, by any other path, including direct
Machine Queue tool calls. Accepted is not succeeded; report only what the job record shows.
