# Config

> [!NOTE]
> This document was designed for both humans and agents.

> [!TIP]
>
> Crush can configure itself via a builtin config skill. That is to say,
> you can generally just tell Crush what you want to configure using natural
> language.

Crush is configured with JSON in `crush.json` (or `.crush.json`). By default,
global config lives at `~/.config/crush/crush.json` on Unix-like systems and
`%USERPROFILE%\.config\crush\crush.json` on Windows.

```json
{
  "$schema": "https://charm.land/crush.json",
  "providers": {
    "ollama": {
      "type": "ollama",
      "base_url": "http://localhost:11434/v1"
    }
  },
  "mcp": {
    "github": {
      "type": "http",
      "url": "https://api.githubcopilot.com/mcp/",
      "headers": {
        "Authorization": "Bearer $GITHUB_TOKEN"
      }
    }
  },
  "permissions": {
    "allowed_tools": ["read", "edit"]
  }
}
```

The `$schema` property enables IDE autocomplete and validation. For the full
reference, see the [JSON schema](../../schema.json).

> [!NOTE]
> The old Bash-based `crushrc` format is no longer supported. A `crushrc` (or
> `.crushrc`) in any config location is ignored with a warning and never
> executed.

## Where config lives

Crush looks for config in the following places, with lower numbers taking
precedence:

| Priority | Unix-like                         | Windows                                  |
| -------- | --------------------------------- | ---------------------------------------- |
| 1        | `./.crush.json`                   | `.\.crush.json`                          |
| 2        | `./crush.json`                    | `.\crush.json`                           |
| 3        | `$XDG_CONFIG_HOME/crush/crush.json` | `%USERPROFILE%\.config\crush\crush.json` |

The upward search walks from the working directory to the project root (the
git worktree root when detected) and never climbs into an unrelated parent
project. On Unix-like systems `/etc/crush/crush.json` is also read as a
system-wide base config when present.

Everything found is deep-merged, with project settings overriding global ones
and `.crush.json` overriding `crush.json` in the same directory.

Data directories (`~/.local/share/crush` on Unix-like systems and
`%LOCALAPPDATA%\crush` on Windows) contain machine-owned JSON state and are
not configuration locations.

> [!NOTE]
> Crush also stores state data in `$XDG_DATA_HOME/crush`
> (`%LOCALAPPDATA%\crush` on Windows). This is application state, and should
> not be edited by hand.

## Top-level structure

```json
{
  "$schema": "https://charm.land/crush.json",
  "models": {},
  "providers": {},
  "mcp": {},
  "options": {},
  "permissions": {},
  "tools": {},
  "hooks": {},
  "env": {}
}
```

### `providers`

Providers are keyed by id. Fields:

| Field                    | Description                                                                                     |
| ------------------------ | ----------------------------------------------------------------------------------------------- |
| `type`                   | API format: `completions`, `responses`, `messages`, or a local type (`ollama`, `llamacpp`, `lmstudio`, `litellm`, `omlx`). Legacy values (`openai`, `openai-compat`, `anthropic`, …) are migrated at load. |
| `name`                   | Display name.                                                                                    |
| `api_key`                | API key. Shell-expanded.                                                                         |
| `base_url`               | API base URL. Shell-expanded.                                                                    |
| `disable`                | Disable this provider without removing it.                                                      |
| `flat_rate`              | Skip cost accumulation (subscription or flat-rate billing).                                     |
| `discover_models`        | Auto-discover models from `/v1/models` and merge them with configured models (default `true`).  |
| `default_capabilities`   | `{ "vision": bool, "audio": bool }` forced on discovered models.                                |
| `system_prompt_prefix`   | Text prepended to the system prompt for this provider.                                          |
| `extra_headers`          | String map of additional HTTP headers. Shell-expanded; headers resolving to empty are dropped.  |
| `extra_body`             | JSON object merged verbatim into OpenAI-compatible request bodies (not shell-expanded).         |
| `provider_options`       | JSON object of provider-specific options.                                                       |
| `aws_auth_refresh`       | Shell command run when AWS credentials expire (Bedrock only).                                   |
| `tool_aliases`           | Map of `alias -> existing tool` shown to the model for this provider.                            |
| `tool_param_aliases`     | Map of `alias -> { param model sends: real tool param }`.                                       |
| `models`                 | Array of custom models registered on this provider.                                             |

The type describes the API format the provider speaks: `completions` (OpenAI
chat completions), `responses` (OpenAI responses), or `messages` (Anthropic
messages). Local providers with a registered enricher (ollama, litellm,
lmstudio, …) keep their own type.

Tool aliases are configured per provider and either argument order is accepted
when exactly one name is a built-in tool. Aliases must not conflict with
existing tool names; invalid or ambiguous pairs are ignored with a warning. The
original tool name stays available. Parameter names can also be remapped per
alias: both the schema shown to the model and the arguments passed to the tool
are rewritten, and parameters you do not remap pass through unchanged. For a
ready-made mapping of OpenCode / Code Mode tool names and parameters onto
Crush's tools, see [OpenCode-style tool aliases](../opencode-aliases/).

```json
{
  "providers": {
    "deepseek": {
      "type": "completions",
      "base_url": "https://api.deepseek.com/v1",
      "api_key": "${DEEPSEEK_API_KEY:?set DEEPSEEK_API_KEY}",
      "tool_aliases": { "peek": "read" },
      "tool_param_aliases": {
        "peek": { "file_path": "path" }
      }
    }
  }
}
```

Headers whose value resolves to the empty string (an unset `$VAR`, a `$(...)`
that prints nothing, or a literal `""`) are dropped from the outgoing request.
This makes env-gated headers safe:

```json
{
  "providers": {
    "openai": {
      "extra_headers": { "OpenAI-Organization": "$OPENAI_ORG_ID" }
    }
  }
}
```

If `OPENAI_ORG_ID` is unset, the header is simply not sent.

### `models`

`models.large` is the primary coding model; `models.small` is used for
summarization. Model references use the same `<provider>/<id>` form printed by
`crush models`, split into `provider` and `model` fields.

```json
{
  "models": {
    "large": {
      "provider": "openai",
      "model": "gpt-4o",
      "think": true,
      "reasoning_effort": "high",
      "max_tokens": 8192
    },
    "small": {
      "provider": "openai",
      "model": "gpt-4o-mini"
    }
  }
}
```

Selected-model fields: `provider` and `model` (required), `reasoning_effort`
(`low`, `medium`, `high`), `think`, `max_tokens`, `temperature`, `top_p`,
`top_k`, `frequency_penalty`, `presence_penalty`, `provider_options`.

Custom models live in a provider's `models` array:

```json
{
  "providers": {
    "deepseek": {
      "type": "completions",
      "base_url": "https://api.deepseek.com/v1",
      "api_key": "$DEEPSEEK_API_KEY",
      "models": [
        {
          "id": "deepseek-chat",
          "name": "Deepseek V3",
          "context_window": 64000,
          "default_max_tokens": 5000,
          "pricing": {
            "input": 0.27,
            "output": 1.1,
            "cache_create": 1.1,
            "cache_hit": 0.07
          },
          "reasoning": { "thinking": "never" },
          "capabilities": { "vision": false, "audio": false }
        }
      ]
    }
  }
}
```

Required model fields are `id`, `name`, `pricing` (`input`, `output`, and
optional `cache_create`, `cache_hit`), `context_window`, `default_max_tokens`,
`reasoning` (`thinking`: `always`, `never`, or `toggleable`), and `capabilities`
(`vision`, `audio`). Optional fields: `type`, `max_attachments`, and `options`
(`temperature`, `top_p`, `top_k`, `frequency_penalty`, `presence_penalty`,
`provider_options`).

### `mcp`

MCP servers are keyed by name.

| Field                | Description                                                                                   |
| -------------------- | --------------------------------------------------------------------------------------------- |
| `type`               | Required: `stdio` (default), `sse`, or `http`.                                                |
| `command`            | Executable for stdio servers. Shell-expanded.                                                 |
| `args`               | Array of arguments for stdio servers. Shell-expanded.                                         |
| `env`                | String map of environment variables for stdio servers. Shell-expanded.                        |
| `url`                | URL for HTTP/SSE servers. Shell-expanded.                                                     |
| `headers`            | String map of HTTP headers for HTTP/SSE servers. Shell-expanded; empty values are dropped.     |
| `timeout`            | Startup timeout in seconds (default 10).                                                      |
| `disabled`           | Disable without removing.                                                                     |
| `disabled_tools`     | Array of server tools to hide.                                                                |
| `enabled_tools`      | Allow list of server tools.                                                                   |
| `sessionless`        | Mark a sessionless server (no `Mcp-Session-Id`) so Crush skips list-changed subscriptions. Unset auto-detects known servers. |
| `oauth`              | Enable OAuth 2.1 for HTTP transport.                                                          |
| `oauth_client_id`    | Pre-registered OAuth client ID. Shell-expanded.                                               |
| `oauth_client_secret`| Pre-registered OAuth client secret. Shell-expanded.                                           |
| `oauth_callback_port`| Fixed localhost port for the OAuth callback.                                                  |
| `channel_enabled`    | Enable this server as a channel (equivalent to `--channels`).                                 |
| `channel_reply`      | Automatic channel reply routing object. See [channels](../channels/).                         |

```json
{
  "mcp": {
    "github": {
      "type": "http",
      "url": "https://api.githubcopilot.com/mcp/",
      "headers": {
        "Authorization": "Bearer $GH_PAT"
      }
    },
    "filesystem": {
      "type": "stdio",
      "command": "node",
      "args": ["/path/to/mcp-server.js"]
    }
  }
}
```

### `hooks`

`hooks` maps an event name to an array of hook objects.

| Field     | Description                                                             |
| --------- | ----------------------------------------------------------------------- |
| `command` | Required. Shell command to execute when the hook fires.                 |
| `name`    | Friendly display name shown in the TUI.                                 |
| `matcher` | Regex tested against the tool name. Omit to match every tool.           |
| `timeout` | Timeout in seconds (default 30).                                        |

```json
{
  "hooks": {
    "PreToolUse": [
      {
        "name": "no-haskell",
        "matcher": "^shell$",
        "command": "./hooks/no-haskell.sh",
        "timeout": 30
      }
    ],
    "TurnEnd": [
      {
        "name": "ding",
        "command": "afplay /System/Library/Sounds/Glass.aiff"
      }
    ]
  }
}
```

Supported events: `PreToolUse`, `PostToolUse`, `PostToolUseFailure`,
`PermissionRequest`, `PermissionResult`, `SessionStart`, `SessionEnd`,
`TurnStart`, `TurnEnd`, `StopFailure`, `Interrupt`, `PreCompact`, and
`PostCompact`. Event names are case-insensitive and accept snake_case. A
`matcher` is only accepted on the events that carry a tool name: `PreToolUse`,
`PostToolUse`, `PostToolUseFailure`, `PermissionRequest`, and
`PermissionResult`. Configuring one elsewhere is a config error.

The `command` is resolved relative to your **current working directory**, not
relative to the config file. Global config hooks must use an absolute path or an
inline command. See the [hooks docs](../hooks/) for the full runtime contract.

### `permissions`

| Field              | Description                                                                 |
| ------------------ | --------------------------------------------------------------------------- |
| `allowed_tools`    | Array of tools that skip permission prompts.                                |
| `blocked_commands` | Extra shell commands to treat as dangerous (prompted for in normal mode).   |
| `allowed_commands` | Shell commands to drop from the dangerous list so they stop prompting.      |
| `safe_commands`    | Exact shell command lines that skip the permission prompt (no extra args).  |

```json
{
  "permissions": {
    "allowed_tools": ["read", "glob", "grep", "edit"],
    "safe_commands": ["go build", "cargo check"]
  }
}
```

To hide a built-in tool from the agent entirely, use `options.disabled_tools`.

### `options`

General Crush behavior, paths, attribution, and the terminal UI.

| Key                            | Type / values                                                                                  |
| ------------------------------ | ---------------------------------------------------------------------------------------------- |
| `context_paths`                | Array of project context file paths appended to defaults.                                     |
| `global_context_paths`         | Array of global context file or folder paths.                                                  |
| `skills_paths`                 | Array of additional Agent Skills directories.                                                  |
| `agents_paths`                 | Array of custom agent directories.                                                             |
| `tui`                          | Terminal UI options object (see below).                                                        |
| `debug`                        | Enable debug logging (default `false`).                                                        |
| `disable_auto_summarize`       | Disable automatic conversation summarization.                                                  |
| `data_directory`               | Directory for per-project data (default `.crush`). Relative paths resolve against cwd.        |
| `disabled_tools`               | Array of built-in tools to hide from the agent.                                                |
| `disable_provider_auto_update` | Disable Catwalk provider/model auto-updates.                                                   |
| `disable_subagents`            | Prevent agents from starting subagents; removes the `subagent` tool.                           |
| `disable_default_providers`    | Ignore all default/embedded providers; providers must be fully specified.                     |
| `attribution`                  | `{ "trailer_style": "none"\|"co-authored-by"\|"assisted-by", "generated_with": bool }`.        |
| `disable_metrics`              | Disable sending anonymous usage metrics.                                                       |
| `initialize_as`                | Context filename created by `crush init` (default `AGENTS.md`).                                |
| `progress`                     | Show indeterminate progress updates (default `true`).                                          |
| `notifications`                | `auto` (default), `native`, `osc`, `bell`, or `disabled`.                                      |
| `disabled_skills`              | Array of skill names to hide from the agent.                                                   |
| `request_timeout`              | Seconds per LLM request; `0` waits forever (default 60).                                       |
| `retry_max_attempts`           | Total attempts per LLM request; `0` retries indefinitely while retryable (default 0).          |
| `retry_initial_delay`          | Seconds before the first retry; later retries double (default 2).                             |
| `retry_max_delay`              | Ceiling in seconds for retry waits; never exceeds 8 (default 8).                               |
| `max_background_jobs`          | Background shell jobs allowed at once (default 50).                                            |
| `pinentry_integrated`          | Render GPG passphrase prompts as a native dialog (default `true`).                             |
| `pinentry_cache_timeout`       | Seconds an entered GPG passphrase stays in memory; `0` disables (default 0).                   |
| `prompts`                      | Map of built-in prompt name to replacement file path.                                          |
| `experimental`                 | Experimental options object (see below).                                                       |
| `coreutils`                    | `turtle`, `system`, `auto` (default), or `off`.                                                |

#### `options.tui`

| Key             | Type / values                                                                                            |
| --------------- | -------------------------------------------------------------------------------------------------------- |
| `compact_mode`  | Use the compact chat layout (default `false`).                                                           |
| `diff_mode`     | `unified` or `split`.                                                                                    |
| `active_theme`  | Theme name (default `murasaki-ink`).                                                                     |
| `transparent`   | Use the terminal background (default `false`).                                                           |
| `mouse`         | Enable terminal mouse capture (default `true`); disable to let the terminal or tmux handle selection.    |
| `nerd_fonts`    | Force glyphs on/off; unset keeps automatic detection.                                                    |
| `reduce_motion` | Disable TUI animations, including spinners.                                                              |
| `scrollbar`     | `default`, `always`, or `never`.                                                                         |
| `exit_banner`   | `default`, `compact`, or `none`.                                                                         |
| `hide_thinking` | Collapse assistant reasoning to a one-line header by default (default `true`).                           |
| `leader`        | Leader key that arms chord keybindings (default `ctrl+x`).                                               |
| `keybindings`   | Map of action to space-separated keys; `leader <key>` puts an action behind the leader key.              |
| `completions`   | `{ "max_depth": int, "max_items": int }`.                                                                 |

```json
{
  "options": {
    "tui": {
      "compact_mode": true,
      "diff_mode": "unified",
      "transparent": true,
      "mouse": false,
      "scrollbar": "always",
      "exit_banner": "compact",
      "leader": "ctrl+x",
      "keybindings": {
        "models": "leader m"
      }
    }
  }
}
```

> [!IMPORTANT]
> These skill paths load by default — you do NOT need `skills_paths` for them:
> `.agents/skills`, `.crush/skills`, `.claude/skills`, `.cursor/skills`.

#### `options.coreutils`

Select which implementation of the Unix core utilities Crush's shell runs for
commands like `ls`, `find`, or `sed`.

- `turtle`: always run
  [`charm.land/turtle`](https://github.com/charmbracelet/turtle)'s
  implementations.
- `system`: prefer the system utilities found in PATH, falling back to Turtle
  when one is missing.
- `auto` (default): Turtle on Windows, the system utilities elsewhere.
- `off`: skip the coreutils middleware entirely, so every core utility resolves
  through the host system.

```json
{
  "options": {
    "coreutils": "turtle"
  }
}
```

The setting applies to the agent's shell tool, `!` commands, and hooks.

#### `options.experimental`

Unfinished features that may change or disappear in any release. Environment
variables win over the config value when set.

| Key                    | Description                                                                             |
| ---------------------- | --------------------------------------------------------------------------------------- |
| `client_server`        | Run the agent in a background server the TUI attaches to (on by default off Windows). Overridden by `CRUSH_CLIENT_SERVER`. |
| `server_ready_timeout` | Seconds a client waits for the server to become ready. Overridden by `CRUSH_SERVER_READY_TIMEOUT`. |
| `server_idle_timeout`  | Seconds the server stays alive after its last workspace closes (default 60).            |
| `server_detach_grace`  | Seconds a workspace survives after a client disconnects (default 10).                   |
| `delegation_tree`      | Render delegation as an inline subagent tree (default `false`).                          |

### `env`

The top-level `env` object sets environment variables at startup, before
providers are configured. Values support shell expansion.

```json
{
  "env": {
    "AWS_PROFILE": "work"
  }
}
```

### `tools`

Per-tool settings: `grep.timeout` and `glob.timeout` in seconds.

```json
{
  "tools": {
    "grep": { "timeout": 30 },
    "glob": { "timeout": 30 }
  }
}
```

## `options.prompts`

Replace one of Crush's built-in prompts with your own file. Available names:
`coder` (main agent system prompt), `task` (sub-agent system prompt), `plan`
(planning agent system prompt), `summary` (conversation compaction), `title`
(session naming), and `initialize` (`crush init`).

```json
{
  "options": {
    "prompts": {
      "coder": "~/.config/crush/prompts/coder.md.tpl",
      "summary": ".crush/summary.md"
    }
  }
}
```

Paths support `~` and `$VARS`. A relative path is resolved against the directory
of the config file that sets it. So `"coder": ".crush/coder.md.tpl"` in a
project's `crush.json` finds the project's file, and `"summary":
"prompts/summary.md"` in your global `~/.config/crush/crush.json` finds
`~/.config/crush/prompts/summary.md` from every project. Both hold when Crush
starts with `--cwd` or runs on a server.

Overrides layer like every other option: one in your global config applies
everywhere, and a project config replaces it name by name. Overriding `coder`
in a project leaves a global `summary` override in place.

For a single run, pass `--prompt name=path`. It can be repeated, wins over any
configured override, and resolves relative paths against the directory you ran
the command from:

```bash
crush --prompt coder=./terse-coder.md.tpl
crush run --prompt summary=./summary.md "tidy up the changelog"
```

When Crush runs through a server, every session in a directory shares one
workspace, so `--prompt` only applies to the session that opens it. A later
`--prompt` asking for different prompts fails rather than being ignored; close
the other sessions in that directory first.

Start from the prompt you are replacing rather than a blank file:
[coder][coder], [task][task], [plan][plan], [summary][summary], [title][title],
[initialize][initialize]. They all live in
[`internal/agent/templates`](https://github.com/charmbracelet/crush/tree/main/internal/agent/templates).

[coder]: https://github.com/charmbracelet/crush/blob/main/internal/agent/templates/coder.md.tpl
[task]: https://github.com/charmbracelet/crush/blob/main/internal/agent/templates/task.md.tpl
[plan]: https://github.com/charmbracelet/crush/blob/main/internal/agent/templates/plan.md.tpl
[summary]: https://github.com/charmbracelet/crush/blob/main/internal/agent/templates/summary.md
[title]: https://github.com/charmbracelet/crush/blob/main/internal/agent/templates/title.md
[initialize]: https://github.com/charmbracelet/crush/blob/main/internal/agent/templates/initialize.md.tpl

The `coder`, `task`, `plan`, and `initialize` prompts are Go templates. Your file
replaces the built-in one completely, so anything the built-in asked for is gone
unless you ask for it too. That includes the pieces you probably want:

```text
{{.AvailSkillXML}}        available skills
{{.WorkingDir}}           where Crush is running
{{.Platform}}             the host OS
{{.GitStatus}}            branch, status, and recent commits
```

Context files are a list rather than text, so pasting `{{.ContextFiles}}` as-is
prints raw Go data. Use the blocks the built-in `coder` prompt uses instead.
For AGENTS.md and friends from the project (use `.GlobalContextFiles` for the
ones from your global config):

```text
{{range .ContextFiles}}
<file path="{{.Path}}">
{{.Content}}
</file>
{{end}}
```

A name that is not on the list above, a file that cannot be read, and a template
Crush cannot parse all fail at startup rather than mid-conversation.

## Custom agents

Custom agents are Markdown files with YAML frontmatter. Crush discovers them
recursively from the directories listed in `options.agents_paths`.

```json
{
  "options": {
    "agents_paths": ["~/.config/crush/agents", "./.crush/agents"]
  }
}
```

These directories load by default, so you do not need `agents_paths` for them:
`$CRUSH_AGENTS_DIR` (when set), `~/.config/crush/agents`, and `.crush/agents`
in the working directory and each ancestor up to the git root. User paths are
searched first, then the global default, then the project directories; a later
definition of the same id wins.

```markdown
---
name: reviewer          # optional; defaults to the filename stem
description: Reviews code changes for correctness and style
base: coder             # optional; defaults to coder (primary) or task (subagent)
model: anthropic/claude#high  # optional provider/model#effort
mode: subagent          # subagent (default), primary, or all
tools: [read, grep, glob]     # optional; defaults to the base agent's tools
disabled: false
---
You are a meticulous code reviewer. Focus on correctness, edge cases, and
consistency with the surrounding code.
```

The body becomes the agent's instructions and is rendered as literal template
data, so `{{` sequences in it are preserved.

- `mode: subagent` agents are invokable by name through the `subagent` tool.
- `mode: primary` and `mode: all` agents appear in the agent picker.
- `tools` is an explicit allow-list; omit it to inherit the base agent's tools.
- `model` applies only when a subagent call does not pass its own `model`
  argument.

The ids `coder`, `task`, `plan`, `read`, and `write` are reserved. A custom
agent that uses one is ignored with a warning.

Plan mode only delegates to custom agents whose effective tools are all
read-only (`glob`, `grep`, `read`). Agents that can run `shell` or MCP tools are
refused under a plan parent, even though the built-in task subagent is allowed
there. This strictness is intentional; plan mode can still use the built-in
task subagent.

Editing an agent file triggers a hot reload within a couple of seconds: the
config is reloaded, custom primary agents are reconciled, and open clients are
notified. Hooks are not re-run with a dedicated event; they read the current
config lazily on the next event.

## `options.working_dir`

`options.working_dir` is no longer honored. A working directory is now session
state: use the `/worktree` command to create or switch the active session's
worktree, or start a new session in the directory you want. An existing value
is ignored with a warning and left in place for one release.

## Shell expansion

Only selected string fields (API keys, URLs, MCP commands and args, headers,
prompt paths) are shell-expanded at load time. Supported constructs: `$VAR`,
`${VAR}`, `${VAR:-default}`, `${VAR:+alt}`, `${VAR:?message}`, and `$(command)`.
An unset variable expands to empty; a failing `$(command)` is a hard error. A
header that resolves to empty is dropped from the request.

## Security

Config files are trusted code: shell-expanded fields run with your shell
privileges at load time, before the UI appears. Don't launch Crush in a
directory whose config you haven't read.

---

## Whatcha think?

We'd love to hear your thoughts on this project. Need help? We gotchu. You can
find us on:

- [Twitter](https://twitter.com/charmcli)
- [Slack](https://charm.land/slack)
- [Discord](https://charm.land/discord)
- [The Fediverse](https://mastodon.social/@charmcli)
- [Bluesky](https://bsky.app/profile/charm.land)

---

Part of [Charm](https://charm.land).

<a href="https://charm.land/"><img width="400" alt="The Charm logo" src="https://stuff.charm.sh/charm-banner-softy.jpg" /></a>

<!--prettier-ignore-->
Charm热爱开源 • Charm loves open source
