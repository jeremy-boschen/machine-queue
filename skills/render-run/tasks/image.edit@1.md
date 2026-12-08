# image.edit@1 under a contract (image engine)

Same contract as `queue://skill/image.generate@1` (read that note): `ext.example-app.params.contract`
{sha256, runtime, models}, explicit seed, every weight hashed, machine speed pinned. Differences:
- The source frame is a job input: `spec.inputs = {"image": "sha256:<blob>"}` (upload_blob first) and the
  contract lists it as a role=input artifact with the same hash; the digest covers the inputs.
- Resolved params carry `_source: "edit"`; the engine builds the instruction-edit graph
  with the frame as `image_1`. Not supported under a contract: face_fix,
  control, upscale, series (stop and report).
- Reference adapter: `$RENDER_RUN/adapters/mq_example_app.py` (SLOTS for image.edit@1 = {image}).
