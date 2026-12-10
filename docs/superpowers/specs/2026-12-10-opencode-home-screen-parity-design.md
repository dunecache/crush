# OpenCode Home Screen Parity

## Goal

Restyle Crush's landing/home screen to visually match OpenCode's empty
screen without changing chat, dialogs, or the global theme.

## Scope

Only the landing surface changes:

- `internal/ui/model/first_screen.go` (render, metadata, hints, footer)
- the `uiOnboarding`/`uiLanding` branches of `generateLayout` and `Draw`
  in `internal/ui/model/ui.go`
- landing tab seeding in `internal/ui/model/navigation.go`
- the shared tab renderer in `internal/ui/model/tabs.go`
- the textarea placeholder in `ui.go`
- landing tests and goldens

## Approved deltas

1. A full-width home tab strip reuses the session tab renderer and pins a
   `+ New session` affordance to the right.
2. The spaced `c r u s h` wordmark becomes the block-font Crush wordmark,
   centred and painted with the existing logo gradient tokens. On terminals
   too narrow for the block mark, a small gradient wordmark is used instead.
3. A dim `crush <version>` line sits under the wordmark. No fake `/update`
   command is shown.
4. The prompt keeps its filled surface and green left bar. Its metadata row
   reads `Build · <model>` (mode first), and the placeholder shows an example.
5. Hints sit below the box, right-aligned, with truthful Crush keys:
   `shift+tab mode` and `ctrl+p commands`.
6. The footer shows only the version, bottom-right. The cwd line moves to
   the context line.

## Tab seeding

On launch, the landing strip is seeded from the most recent root sessions
whose `Directory` matches the current working directory, capped at the
existing session-tab limit. A launch from a different folder matches
nothing and shows no strip. The strip is only seeded when it is empty, so
existing navigation state is never overwritten.

## Non-goals

Chat, dialogs, the sidebar, and theme tokens are untouched. Keybinding
labels remain Crush's real bindings, not OpenCode's.
