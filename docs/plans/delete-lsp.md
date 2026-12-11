# Delete built-in LSP support

Status: **Implemented** on branch `delete-lsp` (pending merge)

## Why

Crush's persistent LSP client spawned a language-server process per
instance/workspace (no sharing), making spawned servers (gopls-class,
100s of MB each) the dominant runtime cost, multiplied by instance
count. The embedded client also cost binary size and maintenance
surface (`powernap` + generated protocol types + 365-server catalog).
Error feedback is available on demand by running builds/tests via the
shell tool, so the persistent session is unnecessary.

## Scope

Full removal (no build tag, no shim):

- `internal/lsp` client/manager/catalog and `internal/lsp/util`
- `powernap`, `sourcegraph/jsonrpc2`, `mitchellh/mapstructure` deps
- Config `lsp` section, `auto_lsp`, `debug_lsp`, LSP defaults
  (`CloneLSPDefaults`), shellconfig `lsp` builtin + options
- Diagnostics in edit/read/write tool results; UI LSP panel/state
- Proto/workspace/backend/client/server LSP APIs (4 REST routes,
  `lsp_event` SSE payload, `GetLSPs`/`GetLSPDiagnostics`)
- Live docs: README, config/crushrc/server docs, crush-config skill,
  generated `schema.json`, bench workflow, dogfood `crush.json`

Accepted breaks: removed REST routes (mixed-version pairs only),
legacy `lsp`/`auto_lsp` JSON keys inert, legacy crushrc `lsp` scripts
fail loudly, custom prompt templates referencing `.Config.LSP` fail.

## Design and plan

- Spec: [`docs/superpowers/specs/2026-12-11-delete-lsp-design.md`](../superpowers/specs/2026-12-11-delete-lsp-design.md)
- Plan: [`docs/superpowers/plans/2026-12-11-delete-lsp.md`](../superpowers/plans/2026-12-11-delete-lsp.md)

## Measured effect (Termux arm64, stripped release build)

- Binary: 120,258,818 B → 119,210,242 B (−1,048,576 B, −0.87%)
- Warm rebuild: 19s → 13s
- Heap: ~0.45 MB/instance (catalog 270,531 B once/process, clone
  73,855 B/workspace, candidate index ~95 KiB/workspace)
- Runtime: no per-instance language-server spawns

Supersedes the LSP half of [`lsp-mcp-perf.md`](lsp-mcp-perf.md).
