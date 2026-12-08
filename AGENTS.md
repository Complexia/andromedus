# Andromedus — Agent Guide

This repository holds the open-source (MIT) **Andromedus** realtime edge platform ([andromedus.dev](https://andromedus.dev)).

## Layout

- `sdk/` — Universal `andromedus` npm package + `andromedus` CLI (zero runtime dependencies; must work on both Node 18+ and Bun).
- `runtime/` — Multi-tenant Cloudflare Worker + Hibernatable Durable Objects edge hub (`api.andromedus.dev`).

## Verification

```bash
cd sdk && bun run typecheck && bun test && bun run build
cd runtime && bun run typecheck && bun test
```
