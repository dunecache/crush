# OpenCode Chat Screen Parity

## Intent

The landing screen already matches OpenCode (PR #102). The chat screen is
the remaining visual gap: Crush's chat is dense (logo-filled sidebar,
per-turn token banners, raised user cards, a long keybind bar), while
OpenCode's is quiet (plain transcript, slim rail, one-line composer
footer). This design closes that gap without touching dialogs or the
global theme.

Why now: the chat screen is what a user sees for the whole session, so
its noise costs more than the landing screen's. Success looks like the
Crush chat screenshot (`crush-chat-screen.png`) reading as calmly as
`0000-chat-session-screen.png` while every shown key and number stays
truthful to Crush.

## Scope

Touched:

- `internal/ui/model/sidebar.go` (rail content, logo removal)
- `internal/ui/model/ui.go` (chat Draw/layout leaves, help-bar
  `ShortHelp`, details overlay wiring)
- `internal/ui/model/composer.go` (metadata/footer rows)
- `internal/ui/model/status_strip.go` (compact strip, if needed)
- `internal/ui/chat/user.go`, `block.go` (user message chrome)
- `internal/ui/chat/messages.go` (`AssistantInfoItem` footer)
- `internal/ui/chat/tools.go` + tool renderers (default-compact tool rows)
- `internal/ui/styles/quickstyle.go` (`Messages.*`, `Sidebar.*`,
  `Editor.*` entries only; no theme/token changes)
- chat goldens/tests

Not touched: dialogs, the global theme palette, the landing screen, the
agent/session layer.

## Non-goals

- No new TUI, no web UI, no static mock.
- No copying OpenCode's `shift+tab agents` hint; Crush's `shift+tab`
  cycles mode and must keep saying so.
- No change to how sessions, tools, or models behave; this is a
  rendering/affordance pass.
- No new configuration knobs unless a decision below needs one.

## Anti-goals

- Hiding information a user cannot recover. Anything removed from the
  default view must be reachable by a key or a click.
- Making the screen pretty by inventing data (fake costs, fake effort
  chips, fake statuses).
- Regressing narrow-terminal (compact mode) behavior.

## Approaches considered

- **A. Mirror OpenCode closely (chosen).** Rebuild the chat layout:
  plain transcript, slim rail, collapsed tool rows, one-line footer.
- **B. Quiet style pass only.** Keep layout and density, dim colors and
  shrink the logo. Smaller diff, but the rail still dominates and the
  column stays narrow, which is the actual complaint.
- **C. Full parity including dialogs.** A plus reworking every dialog.
  Much larger and reopens the theme question Scope A avoided.

Chosen A because it fixes the complaint at the source, reuses the
landing composer/tab work already on the branch, and leaves dialogs and
themes alone. B leaves the noisy rail; C is a second project.

## Current state (grounded)

- Sidebar: `updateSidebarScrollState` (`sidebar.go:66`) stacks title,
  cwd, `modelInfo`, subagents, modified files, LSP, MCP, skills,
  channels, with a fixed logo block drawn above (`sidebar.go:81-93`,
  `drawSidebar` at `sidebar.go:160`). Sidebar width is a constant 32
  (`ui.go:5699`).
- User messages: raised `Block` chrome, surface fill plus a heavy left
  rule and `Padding(1,2)` (`chat/user.go:79-138`, `chat/block.go`,
  `Messages.Block` in `quickstyle.go:1143-1148`).
- Assistant footer: `AssistantInfoItem` prints
  `agent · model · in 9s · 1.3 tok/s` and a `▸ Tokens: …` summary row
  (`chat/messages.go:444-560`).
- Thinking: already collapses to `+ Thought: <summary> · 5s` when
  `TUI.IsThinkingHidden()` (default true; `common.go:155-166`,
  `chat/assistant.go:930-964`).
- Tool rows: exploration tools group into `→ Explored: 2 reads, 1
  search` (`chat/group.go:238-251`); other tools render as panels with a
  `Compactable` interface already available (`chat/tools.go:70-75`).
- Composer: metadata row inside the body (`Build · model · provider ·
  effort · context`; `composer.go:207-273`), cwd:branch footer below the
  frame (`composer.go:278-327`), heavy left rule plus bottom edge
  (`quickstyle.go:964-979`).
- Help bar: `ShortHelp` (`ui.go:5150-5228`) lists many binds;
  `FullHelp` (`ui.go:5232`) is behind `ctrl+g`.
- Details panel: `drawSessionDetails` (`ui.go:8130`) exists but is wired
  only in compact mode (`ui.go:4069`, `4931`).

## Design

### 1. Transcript goes plain

- **User messages** keep a single-column left rule for identity and
  focus/hover, but drop the surface fill and the vertical padding, so a
  prompt reads as text with a margin bar, not a card. `Block` keeps its
  role for tool panels; the user item uses a borderless variant
  (rule only, `Padding(0,2)`). The rule still carries the agent identity
  hue, brightens on hover/focus, and dims while pending, exactly as
  today.
- **Assistant footer** collapses from two lines to one dim line:
  `▸ 24.0K tokens · in 9s` on the final turn, expandable (click / space,
  the existing `Expandable` path) to the per-step table. Drop the model
  name, provider, agent, and tok/s from the transcript: the model lives
  in the composer, the rate lives nowhere (it was noise). This is a
  judgement call; the token total and duration are kept because they are
  the two numbers a user actually checks.
- **Thinking** stays as-is (`+ Thought: …`), matching OpenCode's
  `▸ Thinking`, with only a glyph/style tweak if it reads better.
- **Tool rows** default to compact (one line, status glyph + name +
  primary parameter) for every tool, not just exploration groups, using
  the existing `Compactable`/`isCompact` machinery. Clicking or space
  expands to today's full panel. Running tools keep their spinner.

### 2. Sidebar becomes a slim rail

- Remove the fixed logo block from the chat sidebar entirely (both the
  full and small wordmark paths). Identity is carried by the tab strip
  and session title.
- Default rail content: session title, home-shortened `cwd:branch`, and
  `modelInfo` (model, provider, reasoning, context %, cost). That is the
  OpenCode "title + Context" shape.
- The catalog (subagents, modified files, LSP, MCP, skills, channels)
  moves out of the always-on rail into the Details panel. The existing
  Details binding (`m.keyMap.Chat.Details`) is extended to non-compact
  mode: it opens `drawSessionDetails` as an overlay over the chat area
  in both layouts. In compact mode behavior is unchanged.
- `ctrl+b` still hides/shows the whole rail. Width stays 32 (no change);
  the density change, not the width, is the point.
- The rail keeps the existing auto-hiding scrollbar for the slim content.

### 3. Composer and status line match the landing

- Metadata row becomes `Build · <model>` (mode first), the same string
  the landing prompt uses, dropping provider/effort/context from the row
  (context moves to the status line and rail).
- Below the frame: right-aligned, dim `cwd:branch` (mirroring OpenCode's
  path under the composer). While the agent runs, the left side shows
  `esc interrupt` (already in `composerFooterRow`), and the path stays
  right.
- Hints move to the status bar's right side, short set only:
  `shift+tab mode · ctrl+p commands · ctrl+g more`. `ctrl+g` opens the
  full help. Everything else (`tab`, `ctrl+b`, model, sessions, effort,
  yolo, leader chords, editor keys) stays in `FullHelp`.
- Status bar left side: `ctx 170.4K (16%)` (or `$cost`) when idle,
  `esc interrupt` when busy. Reuse the compact strip's formatting
  (`status_strip.go:75-85`) so the numbers are computed once.
- Keep the composer frame (left rule plus bottom edge). It is Crush's
  identity and reads as a filled input surface already.

### 4. What stays

- The full-width session tab strip (already shared with landing).
- The breadcrumb, picker, pills, and all existing keyboard paths.
- Every key currently bound; the change is which hints are visible by
  default, not which keys work.

## Decisions left to the builder

- Exact glyphs and which dim token each collapsed row uses; follow the
  existing `Tool.*` and `Messages.*` styles rather than adding new ones.
- Whether the Details overlay covers the chat or replaces the rail; pick
  whichever needs less new layout code and keep it dismissible with the
  same key and `esc`.
- Whether the assistant one-line footer should also appear on
  non-final turns (current design says final turn only, mirroring today's
  full-footer rule).
- Golden-file breadth: at minimum a chat-80 and chat-140 golden covering
  transcript, rail, composer, and status bar.

## Verification

- `go build ./...`, `go test ./internal/ui/...`, and the full
  `internal/ui/model` package.
- Manual check at 80x24 (compact) and 140x40 (full): user prompt, tool
  row expand, assistant footer expand, details overlay open/close,
  `ctrl+b` hide/show, resize across the 120x30 breakpoint.
