# comfy.workflow@1 under a contract (comfy engine, explicit ComfyUI API graph)

Every project workflow render is a sealed render-run contract (`queue://skill/render-run`), never a direct
`comfy_workflow` call. The worker refuses a contract that does not match the graph it is about to submit.

## What the call carries
`ext.mq-comfy = {v: 1, params: {contract: {sha256, runtime, models}}}` with the full API graph in the payload:
every node, every input (widgets and links) explicit, one concrete seed per sampler.
- `sha256`: `gate_digest(graph, inputs, models, runtime)` over the exact graph bytes the engine will run
  (after input placeholders are resolved).
- `models`: file name → SHA-256 for every loader file the graph names (unet/diffusion, clip, vae, adapter,
  controlnet, upscale models...), each findable under the engine's `model_roots`, unambiguous by name.
- `runtime`: `comfyui_version`, `pytorch_version`, `python_version` as the engine publishes them.

## What the engine publishes
`contract_gate ["mq-comfy:1"]`, `model_roots`, `comfyui_version`, `pytorch_version`, `python_version`
(kept across restarts in data/comfy-runtime.json once observed).

## What the gate checks before submitting the graph
Every declared widget input of every node set (no ComfyUI defaults; unconnected optional sockets are fine);
weights re-hashed from disk equal `models`; runtime equals; graph digest equals. The recipe then carries
`contract` and `runtime`. Note: ComfyUI's prompt cache may return a cached image for an identical graph, so
identical bytes on a repeat is not proof of an independent re-execution.

## Adapter (ships with the skill)
`$RENDER_RUN/adapters/mq_comfy.py` and `draft.py`; template `recipes/gate-test-mac-v1.draft.json`.
