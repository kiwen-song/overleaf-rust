# Overleaf Rust Services

This workspace contains Rust service replacements for selected Overleaf services.
The official upstream source remains in `../overleaf-main` and should be treated
as the compatibility reference.

## Current Status

`crates/document-updater` is the first replacement target. It currently provides:

- `/status`
- `/health_check`, `/health_check/redis`, `/health_check/redis_cluster`
- `GET /project/:project_id/doc/:doc_id`
- `GET /project/:project_id/doc/:doc_id/peek`
- `GET|POST /project/:project_id/doc` and `/get_and_flush_if_old`
- `GET /project/:project_id/ranges`
- `GET /project/:project_id/last_updated_at`
- `POST /project/:project_id/clearState`
- `POST /project/:project_id/block`
- `POST /project/:project_id/unblock`

Write paths that require ShareJS OT migration return `501 Not Implemented`.
This is intentional: the service should fail clearly until the write path is
ported and contract-tested.

The write-path foundation now exists in library code:

- `crates/overleaf-ot` ports ShareJS text apply/compose/transform behavior.
- `overleaf-ot` applies current and stale ShareJS updates with Node-compatible
  UTF-16 positioning, previous-op transform, duplicate source detection, update
  sanitization, hash validation, metadata preservation, and line splitting.
- `crates/overleaf-redis` includes the Redis `updateDocument` equivalent for
  doclines/version/hash/ranges/docOps/unflushedTime updates, plus typed
  retrieval of previous `DocOps` as ShareJS updates.
- `crates/document-updater` now has a testable internal write service that
  reads document state, loads previous `DocOps`, applies/transforms the incoming
  ShareJS update under the Redis document lock, and commits the Redis document
  update.

These pieces are intentionally not exposed through HTTP yet. The remaining work
is to connect ranges/history updates and real-time broadcasting before enabling
write routes.

## Local Checks

```powershell
cargo check
cargo test
```

## Running With Overleaf Develop Compose

From `overleaf-main/develop`, build and run with the Rust override:

```powershell
docker compose -f docker-compose.yml -f ..\..\rust-services\compose\docker-compose.rust.yml up --build
```

The override replaces the existing `document-updater` service while keeping the
same service name, port, and environment contract used by the rest of Overleaf.
