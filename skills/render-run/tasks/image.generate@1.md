# image.generate@1 and image.edit@1 under a contract (image engine)

Every project render of these tasks is a sealed render-run contract (`queue://skill/render-run`), never a
direct `image_generate` / `image_edit` call. The worker refuses a contract that does not match what it is
about to run; a call without a contract is not verified at all.

## What the call carries
`ext.example-app = {v: 1, params: {<engine params>, contract: {sha256, runtime, models}}}` with an explicit
non-negative `payload.seed`.
- `sha256`: digest over `{resolved engine params, machine_speed}`, the job inputs, `models` and `runtime`
  (`mq_engine_comfy.contract.params_digest`). The resolved params are exactly what the engine resolves from
  payload + params (steps default 25, cfg default 1.0). `machine_speed` is the
  engine's per-machine speed patches for the model (capability `speed:<model_id>`, entries `attention=...`,
  `easycache=...`), `{}` when it has none: EasyCache changes the image, so it is pinned.
- `models`: file name → SHA-256 for every weight the render uses: the engine's `weights:<model_id>` entries
  (diffusion, clip, vae or checkpoint) plus every adapter named. Paths must sit under the engine's `model_roots`.
- `runtime`: `comfyui_version`, `pytorch_version`, `python_version` exactly as the engine publishes them.

## What the engine publishes (registry capabilities)
`contract_gate ["example-app:1"]`, `model_roots`, `weights:<model_id>`, `speed:<model_id>`, `comfyui_version`,
`pytorch_version`, `python_version`. If `speed:` or the versions are missing the engine is still starting;
wait, do not submit.

## What the gate checks before rendering
Seed explicit; every ComfyUI widget in the built graph set explicitly (no ComfyUI defaults; an unconnected
optional socket is fine); every weight file re-hashed from disk equals `models`; runtime equals; the digest
recomputed on the worker equals `sha256`. The job recipe then carries `contract` (verified_at, models with
paths, runtime) and the exact graph. Unsupported under a contract: face_fix, control, upscale (stop and report).

## Adapter
`$RENDER_RUN/adapters/mq_example_app.py` (prepare/submit, API 1) and `draft_example_app.py` (fills the
digest, models and `runtime.determinism = {resolved_params, machine_speed}` from the registry). Copy the
nearest sealed proof draft in `recipes/` as the template.
