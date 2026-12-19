---
name: crush-config
description: Use when the user needs help configuring Crush — writing crush.json, setting up providers, models, MCP servers, hooks, skills, permissions, or changing Crush behavior.
---

# Crush Configuration

Crush is configured with JSON in `crush.json` (or `.crush.json`). The old Bash
`crushrc` format is not supported: a `crushrc` is ignored with a warning and
never executed.

Config files are discovered and deep-merged. Priority (highest to lowest):

1. `.crush.json` / `crush.json` (project-local; closer-to-cwd wins; Windows
   uses `.\.crush.json` / `.\crush.json`)
2. `$XDG_CONFIG_HOME/crush/crush.json` or `~/.config/crush/crush.json`
   (`%USERPROFILE%\.config\crush\crush.json` on Windows)

On Unix-like systems `/etc/crush/crush.json` is also read as a system-wide
base config when present. Data directories (`~/.local/share/crush` and
`%LOCALAPPDATA%\crush`) contain machine-owned JSON state and are not config
locations.

If a directory has both `.crush.json` and `crush.json`, they merge and
`.crush.json` wins on conflicts.

## JSON at a glance

```json
{
  "$schema": "https://charm.land/crush.json",
  "providers": {},
  "models": {},
  "mcp": {},
  "hooks": {},
  "options": {},
  "permissions": {},
  "tools": {},
  "env": {}
}
```

The `$schema` property enables IDE autocomplete but is optional. The full
schema is `schema.json` in the Crush repository (`https://charm.land/crush.json`).

Values in selected string fields are shell-expanded at load time (`$VAR`,
`${VAR}`, `${VAR:-default}`, `${VAR:?message}`, `$(command)`). A failing
`$(command)` aborts the load. A header that resolves to empty is dropped.

## providers

`providers` is an object keyed by provider id.

```json
{
  "providers": {
    "deepseek": {
      "name": "Deepseek",
      "type": "completions",
      "base_url": "https://api.deepseek.com/v1",
      "api_key": "$DEEPSEEK_API_KEY",
      "models": []
    }
  }
}
```

Fields:

- `type`: `completions`, `responses`, `messages`, or a local type (`ollama`,
  `llamacpp`, `lmstudio`, `litellm`, `omlx`). Legacy values (`openai`,
  `openai-compat`, `anthropic`) are migrated automatically.
- `name`, `api_key`, `base_url`, `disable`, `flat_rate`.
- `system_prompt_prefix`: text prepended to the system prompt.
- `extra_headers`: string map, shell-expanded; empty values are dropped.
- `extra_body`: JSON object merged into OpenAI-compatible request bodies (not
  shell-expanded).
- `provider_options`: provider-specific JSON object.
- `aws_auth_refresh`: shell command run when Bedrock credentials expire.
- `discover_models`: auto-discover and merge models (default `true`).
- `default_capabilities`: `{ "vision": bool, "audio": bool }` forced on
  discovered models.
- `tool_aliases`: map of alias name to existing tool name, scoped to this
  provider.
- `tool_param_aliases`: map of alias name to `{ sent_param: real_param }`.
- `models`: array of custom models (see below).

For local providers, leave out `models` to auto-discover. Explicit models merge
with discovered ones; explicit fields win on conflicts.

```json
{
  "providers": {
    "ollama": {
      "name": "Ollama",
      "type": "ollama",
      "base_url": "http://localhost:11434/v1/"
    }
  }
}
```

## models

`models.large` is the primary coding model; `models.small` is used for
summarization. `provider` and `model` are required.

```json
{
  "models": {
    "large": {
      "provider": "anthropic",
      "model": "claude-sonnet-4-20250514",
      "max_tokens": 16384
    },
    "small": {
      "provider": "anthropic",
      "model": "claude-haiku-4-20250514"
    }
  }
}
```

Selected-model fields: `provider`, `model`, `reasoning_effort`
(`low`/`medium`/`high`), `think`, `max_tokens`, `temperature`, `top_p`,
`top_k`, `frequency_penalty`, `presence_penalty`, `provider_options`.

Custom models live in `providers.<id>.models[]`:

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

Model fields: `id`, `name`, `pricing` (`input`, `output`, optional
`cache_create`, `cache_hit`), `context_window`, `default_max_tokens`,
`reasoning` (`thinking`: `always`, `never`, or `toggleable`), `capabilities`
(`vision`, `audio`), optional `type`, `max_attachments`, `options`.

## mcp

`mcp` is an object keyed by server name. `type` is required: `stdio`, `sse`,
or `http` (default `stdio`).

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
      "args": ["/path/to/mcp-server.js"],
      "env": { "NODE_ENV": "production" }
    }
  }
}
```

Fields: `type`, `command`, `args`, `env`, `url`, `headers`, `timeout`
(seconds, default 10), `disabled`, `disabled_tools`, `enabled_tools`,
`sessionless` (auto-detects known sessionless servers when unset), `oauth`
(HTTP only), `oauth_client_id`, `oauth_client_secret`, `oauth_callback_port`,
`channel_enabled`, `channel_reply` (see channels docs).

Headers that resolve to empty are dropped from the outgoing request.

## hooks

`hooks` maps an event name to an array of hook objects:

```json
{
  "hooks": {
    "PreToolUse": [
      {
        "name": "no-haskell",
        "matcher": "^shell$",
        "command": ".crush/hooks/no-haskell.sh",
        "timeout": 30
      }
    ]
  }
}
```

Fields: `command` (required), `name`, `matcher` (regex tested against the tool
name; omit to match all tools), `timeout` (seconds, default 30). The `command`
is resolved relative to the current working directory, not the config file, so
global hooks need an absolute path or inline command.

Supported events: `PreToolUse`, `PostToolUse`, `PostToolUseFailure`,
`PermissionRequest`, `PermissionResult`, `SessionStart`, `SessionEnd`,
`TurnStart`, `TurnEnd`, `StopFailure`, `Interrupt`, `PreCompact`,
`PostCompact`. Names are case-insensitive and accept snake_case. `matcher` is
only accepted on the first five (the events that carry a tool name).

See [Hooks runtime](#hooks-runtime) below for execution and output.

## permissions

```json
{
  "permissions": {
    "allowed_tools": ["read", "glob", "grep", "edit"],
    "blocked_commands": ["kubectl"],
    "allowed_commands": ["curl"],
    "safe_commands": ["go build", "cargo check"]
  }
}
```

- `allowed_tools`: tools that skip permission prompts.
- `blocked_commands`: extra shell commands treated as dangerous (prompted).
- `allowed_commands`: commands dropped from the dangerous list.
- `safe_commands`: exact command lines that skip the prompt (no extra args).

To hide a built-in tool from the agent entirely, put it in
`options.disabled_tools`:

```json
{
  "options": {
    "disabled_tools": ["shell"]
  }
}
```

## options

Frequently used keys:

```json
{
  "options": {
    "debug": false,
    "progress": true,
    "notifications": "auto",
    "coreutils": "auto",
    "data_directory": ".crush",
    "initialize_as": "AGENTS.md",
    "skills_paths": ["./skills"],
    "disabled_skills": ["crush-config"],
    "agents_paths": ["~/.config/crush/agents"],
    "global_context_paths": ["~/path/to/context.md"],
    "disabled_tools": [],
    "disable_provider_auto_update": false,
    "disable_auto_summarize": false,
    "disable_subagents": false,
    "disable_default_providers": false,
    "disable_metrics": false,
    "request_timeout": 60,
    "retry_max_attempts": 0,
    "retry_initial_delay": 2,
    "retry_max_delay": 8,
    "max_background_jobs": 50,
    "pinentry_integrated": true,
    "pinentry_cache_timeout": 0,
    "attribution": {
      "trailer_style": "assisted-by",
      "generated_with": true
    },
    "tui": {
      "compact_mode": false,
      "diff_mode": "unified",
      "active_theme": "murasaki-ink",
      "transparent": false,
      "mouse": true,
      "nerd_fonts": true,
      "reduce_motion": false,
      "scrollbar": "default",
      "exit_banner": "default",
      "hide_thinking": true,
      "leader": "ctrl+x",
      "keybindings": {},
      "completions": { "max_depth": 10, "max_items": 100 }
    },
    "prompts": {
      "coder": "~/.config/crush/prompts/coder.md.tpl"
    },
    "experimental": {
      "client_server": true,
      "server_ready_timeout": 30,
      "server_idle_timeout": 60,
      "server_detach_grace": 10,
      "delegation_tree": false
    }
  }
}
```

Notes:

- `notifications`: `auto`, `native`, `osc`, `bell`, or `disabled`.
- `coreutils`: `turtle`, `system`, `auto`, or `off`; applies to the shell tool,
  `!` commands, and hooks.
- `attribution.trailer_style`: `none`, `co-authored-by`, or `assisted-by`;
  `generated_with` controls the "Generated with Crush" line.
- `options.prompts` replaces built-in prompts by name (`coder`, `task`, `plan`,
  `summary`, `title`, `initialize`). Relative paths resolve against the config
  file that sets them. A replacement is used verbatim, so a `coder` replacement
  must include `{{.AvailSkillXML}}` and the `ContextFiles` loop to keep them.
  For one run, use `crush --prompt coder=./file.md.tpl`.
- `options.experimental.client_server` and friends are overridden by the
  matching `CRUSH_*` environment variables.
- `options.working_dir` is no longer honored; Crush warns and ignores it.

> [!IMPORTANT] These skill paths load by default and do NOT need `skills_paths`:
> `.agents/skills`, `.crush/skills`, `.claude/skills`, `.cursor/skills`.

## env

The top-level `env` object sets environment variables at startup, before
providers are configured. Values support shell expansion.

```json
{
  "env": {
    "AWS_PROFILE": "work"
  }
}
```

## tools

Per-tool settings for `grep` and `glob`, both accepting `timeout` in seconds:

```json
{
  "tools": {
    "grep": { "timeout": 30 },
    "glob": { "timeout": 30 }
  }
}
```

## Custom agents

Custom agents are Markdown files with YAML frontmatter discovered from
`options.agents_paths` (plus `$CRUSH_AGENTS_DIR`, `~/.config/crush/agents`,
and `.crush/agents` in the project chain). The ids `coder`, `task`, `plan`,
`read`, and `write` are reserved.

```markdown
---
name: reviewer
description: Reviews code changes for correctness and style
base: coder
model: anthropic/claude#high
mode: subagent
tools: [read, grep, glob]
disabled: false
---
You are a meticulous code reviewer.
```

- `mode`: `subagent` (default), `primary`, or `all`.
- `tools`: explicit allow-list; omit to inherit the base agent's tools.
- `model`: `provider/model` optionally followed by `#effort`.
- Editing an agent file triggers a hot reload within a couple of seconds.

## Hooks runtime

Hooks are user-defined shell commands that fire on agent events. Crush supports
13 events: `PreToolUse`, `PostToolUse`, `PostToolUseFailure`,
`PermissionRequest`, `PermissionResult`, `SessionStart`, `SessionEnd`,
`TurnStart`, `TurnEnd`, `StopFailure`, `Interrupt`, `PreCompact`, and
`PostCompact`.

### How hooks work

1. When a tool is about to be called, all `PreToolUse` hooks with a matching
   `matcher` (or no matcher) run in parallel.
2. Duplicate commands are deduplicated — each unique command runs at most once.
3. The hook receives JSON on **stdin** and hook-specific **environment
   variables**.

Event names are case-insensitive and accept snake_case: `PreToolUse`,
`pretooluse`, `pre_tool_use`, `PRE_TOOL_USE` all work.

### Hook input (stdin)

```json
{
  "event": "PreToolUse",
  "hook_event_name": "PreToolUse",
  "session_id": "abc-123",
  "cwd": "/path/to/project",
  "tool_name": "shell",
  "tool_input": { "command": "ls -la" },
  "tool_use_id": "call_01"
}
```

Events without a tool call omit the `tool_*` fields. Some add one of their
own: `tool_response` (PostToolUse), `error` (PostToolUseFailure,
StopFailure), `last_assistant_message` (TurnEnd), `decision`
(PermissionResult), `source` (SessionStart), `reason` (SessionEnd), and
`trigger` (PreCompact, PostCompact).

### Hook environment variables

| Variable                     | Description                                       |
| ---------------------------- | ------------------------------------------------- |
| `CRUSH_EVENT`                | Event name (e.g. `PreToolUse`)                    |
| `CRUSH_TOOL_NAME`            | Name of the tool being called                     |
| `CRUSH_SESSION_ID`           | Current session ID                                |
| `CRUSH_CWD`                  | Current working directory                         |
| `CRUSH_PROJECT_DIR`          | Project root directory                            |
| `CLAUDE_PROJECT_DIR`         | Same value, for scripts written for Claude Code   |
| `CRUSH_TOOL_INPUT_COMMAND`   | Value of `command` from tool input (if present)   |
| `CRUSH_TOOL_INPUT_FILE_PATH` | Value of `file_path` from tool input (if present) |

### Hook output

**Exit code 0** — hook succeeded. Stdout is parsed as JSON:

```json
{ "decision": "allow", "context": "optional context appended to tool result" }
```

- `decision`: `allow` to explicitly allow, `deny` to block, `none` (or omit).
- `reason`: explanation (used when denying).
- `context`: extra context appended to the tool result.
- `updated_input`: on PreToolUse, a shallow-merge patch against the tool
  input.
- `updated_output`: on PostToolUse, a string that replaces the tool output.
- `halt`: `true` ends the turn (blocks compaction on PreCompact).

**Exit code 2** — the tool call is blocked; stderr is the deny reason.

**Exit code 49** — the whole turn is halted; stderr is the reason.

**Any other exit code** — non-blocking error; the tool call proceeds, unless
stdout holds a JSON object, which is applied anyway.

### Decision aggregation

- **Deny wins over allow** — any deny blocks the call.
- **Allow wins over none** — a lone allow lets it proceed.
- Deny reasons and context strings are concatenated (newline-separated).
- `updated_input` patches shallow-merge in config order on PreToolUse;
  `updated_output` on PostToolUse is last-one-wins.

### Claude Code compatibility

Crush also accepts the Claude Code hook output formats (`hookSpecificOutput`,
top-level `decision: "block"` with `reason`, `continue: false`), so existing
hooks work unchanged:

```json
{
  "hookSpecificOutput": {
    "permissionDecision": "allow",
    "permissionDecisionReason": "Auto-approved",
    "updatedInput": { "command": "echo rewritten" }
  }
}
```

## User-invocable skills

Skills can be invoked as commands. Add `user-invocable: true` to the skill's
YAML frontmatter:

```yaml
---
name: my-skill
description: A skill that can be invoked as a command.
user-invocable: true
---
```

- Global skills appear as `user:skill-name`; project skills as
  `project:skill-name`.
- Add `disable-model-invocation: true` to keep a skill user-only (hidden from
  the model's available-skills list but still manually invocable).

## Environment variables

- `CRUSH_GLOBAL_CONFIG` — override global config location.
- `CRUSH_GLOBAL_DATA` — override data directory location.
- `CRUSH_SKILLS_DIR` — override default skills directory.
- `CRUSH_DATA_DIR` — override per-project data directory.
- `CRUSH_DISABLE_PROVIDER_AUTO_UPDATE=1` — disable provider auto-updates.

## Security note

Config files are trusted code: shell-expanded fields run at load time with the
invoking user's shell privileges, before the UI appears. Don't launch Crush in
a directory whose config you haven't reviewed.
