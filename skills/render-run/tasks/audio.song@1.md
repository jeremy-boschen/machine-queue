# audio.song@1 under a contract (audio engine)

Every project song is a sealed render-run contract (`queue://skill/render-run`), never a direct `audio_song`
call. The worker refuses a contract that does not match what it is about to run.

## What the call carries
`ext.media-worker = {v: 1, params: {id, title, settings: {<every engine field>}, contract: {sha256,
runtime, models}}}`; `payload.seed`, `payload.lyrics` and `payload.style` repeat the settings.
- `settings` gives every field the engine lists in capability `settings_fields` (all explicit keys,
  including stage, render_mode, seconds, ode_steps, sampling fields,
  device, profile, adapters). Nothing is left to the worker's defaults. `seed` is an explicit non-negative int.
- `sha256`: digest over the canonical request (adapters by file name), job inputs, `models` and `runtime`.
- `models`: `example-audio-3B/model.safetensors`, `example-audio-vae/model.safetensors`
  (capabilities `weights:<folder>/model.safetensors`) plus every adapter file named in `settings.adapters`,
  each with its SHA-256; paths under the engine's `model_roots`.
- `runtime`: `python_version`, `torch_version`, `engine_version`, `fingerprint_hash` (the engine's stack
  fingerprint from a probe render; take it from a previous take's recipe on that machine). Optional: os, chip,
  fingerprint_probe (a string, e.g. "1").

## What the engine publishes
`contract_gate ["media-worker:1"]`, `model_roots`, `settings_fields`, `weights:*`, `python_version`,
`torch_version`, `engine_version`, `adapters`, `profiles`, `devices`.

## What the gate checks before rendering
All settings fields present; seed explicit; weights re-hashed equal `models`; versions and fingerprint equal;
digest recomputed equals `sha256`. The recipe then carries `contract` (verified_at, runtime incl. os/chip,
models).

## Adapter
`$RENDER_RUN/adapters/mq_media_worker.py` and `draft_media_worker.py` (fills digest, models and
`runtime.determinism = {request}` from the registry; stringifies fingerprint_probe). Template: the sealed
proof draft `recipes/media-worker-gate-test-v1.draft.json`.
