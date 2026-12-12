#!/usr/bin/env python3
"""Tiny scripted MCP stdio server fixture for supervisor/tests/mcp_mock.rs.

Newline-delimited JSON-RPC 2.0 on stdin/stdout, diagnostics on stderr.
Modes via MOCK_MCP_MODE: normal, die-on-call, slow-init, hang-init.
Env: MOCK_MCP_LOG (append received requests as JSON lines),
MOCK_MCP_PIDFILE (write pid at startup).
"""

import base64
import json
import os
import signal
import sys
import time

MODE = os.environ.get("MOCK_MCP_MODE", "normal")

# Terminate-delay seam (round-2 park-window test): when set, the
# process lingers this many ms on SIGTERM and after stdin EOF
# (then exits), appending to MCP_MOCK_TERM_MARKER when termination
# begins. Unset = historical behavior (immediate exit).
TERM_DELAY_MS = int(os.environ.get("MCP_MOCK_TERM_DELAY_MS", "0") or "0")
TERM_MARKER = os.environ.get("MCP_MOCK_TERM_MARKER", "")


def mark_terminating():
    if TERM_MARKER:
        with open(TERM_MARKER, "a", encoding="utf-8") as fh:
            fh.write("TERM\n")


def _term_delay_handler(signum, frame):
    mark_terminating()
    time.sleep(TERM_DELAY_MS / 1000)
    os._exit(0)
LOG = os.environ.get("MOCK_MCP_LOG", "")
PIDFILE = os.environ.get("MOCK_MCP_PIDFILE", "")
SPAWNS = os.environ.get("MOCK_MCP_SPAWNS", "")

# 1-based index of this process among spawns sharing MOCK_MCP_SPAWNS.
SPAWN_INDEX = 1
if SPAWNS:
    try:
        with open(SPAWNS, encoding="utf-8") as fh:
            SPAWN_INDEX = len(fh.read().splitlines()) + 1
    except FileNotFoundError:
        SPAWN_INDEX = 1
    with open(SPAWNS, "a", encoding="utf-8") as fh:
        fh.write(str(os.getpid()) + "\n")


def log(obj):
    if LOG:
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(obj) + "\n")


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def result(req_id, value):
    send({"jsonrpc": "2.0", "id": req_id, "result": value})


CHANGED = False
LIST_CALLS = 0

# Channel mode (Task 4): MOCK_MCP_CHANNEL=1 declares the
# claude/channel experimental capability and advertises two
# send tools; MOCK_MCP_CHANNEL_PUSH=1 pushes one
# notifications/claude/channel right after notifications/initialized
# (params from MOCK_MCP_CHANNEL_PARAMS JSON, or a default DM push).
CHANNEL = os.environ.get("MOCK_MCP_CHANNEL") == "1"
CHANNEL_PUSHED = False


def main():
    global CHANGED, LIST_CALLS, CHANNEL_PUSHED
    if TERM_DELAY_MS:
        signal.signal(signal.SIGTERM, _term_delay_handler)
    if PIDFILE:
        with open(PIDFILE, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
    print("mock mcp server ready", file=sys.stderr, flush=True)
    if MODE == "slow-init":
        time.sleep(float(os.environ.get("MOCK_SLOW_INIT_SECS", "0.6")))
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except ValueError:
            continue
        log(req)
        method = req.get("method", "")
        req_id = req.get("id")
        params = req.get("params") or {}
        if method == "initialize":
            if MODE == "hang-init":
                time.sleep(3600)
            result(
                req_id,
                {
                    "protocolVersion": params.get(
                        "protocolVersion", "2025-11-25"
                    ),
                    "capabilities": {
                        "tools": {"listChanged": True},
                        "prompts": {},
                        "resources": {},
                        **(
                            {"experimental": {"claude/channel": {}}}
                            if CHANNEL
                            else {}
                        ),
                    },
                    "serverInfo": {"name": "mock", "version": "1.0.0"},
                },
            )
        elif method == "ping":
            if MODE == "ping-fail-first" and SPAWN_INDEX == 1:
                send(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "ping refused"},
                    }
                )
            else:
                result(req_id, {})
        elif method == "tools/list":
            LIST_CALLS += 1
            if MODE == "fail-second-list" and LIST_CALLS >= 2:
                send(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": "list refused"},
                    }
                )
                continue
            tools = [
                {
                    "name": "echo",
                    "description": "Echo text back",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"text": {"type": "string"}},
                        "required": ["text"],
                    },
                },
                {
                    "name": "boom",
                    "description": "Exit without answering",
                    "inputSchema": {"type": "object", "properties": {}},
                },
                {
                    "name": "picture",
                    "description": "Return an image",
                    "inputSchema": {"type": "object", "properties": {}},
                },
                {
                    "name": "notify",
                    "description": "Send a notification, then answer",
                    "inputSchema": {"type": "object", "properties": {}},
                },
                {
                    "name": "envprobe",
                    "description": "Report selected env vars",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "keys": {"type": "array", "items": {"type": "string"}}
                        },
                    },
                },
                {
                    "name": "slow",
                    "description": "Sleep then answer",
                    "inputSchema": {"type": "object", "properties": {}},
                },
                {
                    "name": "flood",
                    "description": "Echo a large text argument",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"text": {"type": "string"}},
                    },
                },
            ]
            if CHANGED:
                tools.append(
                    {
                        "name": "extra",
                        "description": "Appears after list_changed",
                        "inputSchema": {"type": "object", "properties": {}},
                    }
                )
            if CHANNEL:
                tools.extend(
                    [
                        {
                            "name": "send_message_to_user",
                            "description": "Send a direct message",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "user_id": {"type": "string"},
                                    "message": {"type": "string"},
                                },
                                "required": ["user_id", "message"],
                            },
                        },
                        {
                            "name": "send_message_to_group",
                            "description": "Send a group message",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "group_id": {"type": "string"},
                                    "message": {"type": "string"},
                                },
                                "required": ["group_id", "message"],
                            },
                        },
                        {
                            "name": "floodpush",
                            "description": "Emit a burst of channel notifications",
                            "inputSchema": {"type": "object", "properties": {}},
                        },
                    ]
                )
            result(req_id, {"tools": tools})
        elif method == "tools/call":
            name = params.get("name", "")
            arguments = params.get("arguments") or {}
            if name == "boom" and MODE == "die-on-call":
                sys.stdout.flush()
                sys.stderr.flush()
                os._exit(3)
            if name == "slow":
                time.sleep(float(os.environ.get("MOCK_SLOW_SECS", "1.6")))
                result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": "slow-done"}],
                        "isError": False,
                    },
                )
            elif name == "envprobe":
                keys = arguments.get("keys") or []
                text = "\n".join(f"{k}={os.environ.get(k, '<unset>')}" for k in keys)
                result(
                    req_id,
                    {"content": [{"type": "text", "text": text}], "isError": False},
                )
            elif name == "picture":
                result(
                    req_id,
                    {
                        "content": [
                            {"type": "text", "text": "pic"},
                            {
                                "type": "image",
                                "data": base64.b64encode(b"fakepng").decode(),
                                "mimeType": "image/png",
                            },
                        ],
                        "isError": False,
                    },
                )
            elif name == "notify":
                if os.environ.get("MOCK_MCP_NOTIFY_CHANGED") == "1":
                    # Flip the advertised tool set and announce it:
                    # the next tools/list gains the "extra" tool.
                    CHANGED = True
                    send(
                        {
                            "jsonrpc": "2.0",
                            "method": "notifications/tools/list_changed",
                            "params": {},
                        }
                    )
                send(
                    {
                        "jsonrpc": "2.0",
                        "method": "notifications/mock_ping",
                        "params": {"n": 1},
                    }
                )
                result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": "notified"}],
                        "isError": False,
                    },
                )
            elif name == "floodpush":
                # Burst of channel pushes (post-gate, for the
                # bounded-queue test): count from env, default 300.
                count = int(os.environ.get("MOCK_MCP_CHANNEL_PUSH_COUNT", "300"))
                for i in range(count):
                    send(
                        {
                            "jsonrpc": "2.0",
                            "method": "notifications/claude/channel",
                            "params": {
                                "content": f"flood-{i}",
                                "meta": {"sender": "+1000"},
                            },
                        }
                    )
                result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": "flooded"}],
                        "isError": False,
                    },
                )
            elif name == "fail":
                result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": "tool failed"}],
                        "isError": True,
                    },
                )
            else:
                text = arguments.get("text")
                if text is None:
                    text = json.dumps(arguments, sort_keys=True)
                result(
                    req_id,
                    {
                        "content": [{"type": "text", "text": text}],
                        "isError": False,
                    },
                )
        elif method == "resources/list":
            result(
                req_id,
                {
                    "resources": [
                        {
                            "uri": "mock://hello",
                            "name": "Hello",
                            "mimeType": "text/plain",
                        }
                    ]
                },
            )
        elif method == "resources/read":
            result(
                req_id,
                {
                    "contents": [
                        {
                            "uri": params.get("uri", ""),
                            "mimeType": "text/plain",
                            "text": "hello resource",
                        }
                    ]
                },
            )
        elif method == "prompts/list":
            result(
                req_id,
                {
                    "prompts": [
                        {
                            "name": "greet",
                            "description": "Greet someone",
                            "arguments": [
                                {"name": "who", "description": "Who", "required": True}
                            ],
                        }
                    ]
                },
            )
            if MODE == "stop-after-init" or (
                MODE == "stop-after-init-first2" and SPAWN_INDEX <= 2
            ):
                # Never read stdin again: writes from the client
                # block once the pipe buffer fills. The "-first2"
                # variant wedges the first two spawns (initial +
                # ping-timeout renew), so the mid-write cancel
                # lands on spawn 2 and the NEXT renew (spawn 3)
                # lands on a healthy server.
                time.sleep(3600)
        elif method == "prompts/get":
            who = (params.get("arguments") or {}).get("who", "world")
            result(
                req_id,
                {
                    "description": "Greeting prompt",
                    "messages": [
                        {
                            "role": "user",
                            "content": {"type": "text", "text": f"Hello {who}"},
                        },
                        {
                            "role": "assistant",
                            "content": {"type": "text", "text": "hi"},
                        },
                    ],
                },
            )
        elif req_id is None:
            # Notification (e.g. notifications/initialized): no response.
            if (
                method == "notifications/initialized"
                and not CHANNEL_PUSHED
                and os.environ.get("MOCK_MCP_CHANNEL_PUSH") == "1"
            ):
                CHANNEL_PUSHED = True
                raw = os.environ.get("MOCK_MCP_CHANNEL_PARAMS", "")
                params = (
                    json.loads(raw)
                    if raw
                    else {
                        "content": "hello from channel",
                        "meta": {"sender": "+15551234567"},
                    }
                )
                msg = {
                    "jsonrpc": "2.0",
                    "method": "notifications/claude/channel",
                    "params": params,
                }
                if os.environ.get("MOCK_MCP_CHANNEL_PUSH_ID"):
                    msg["id"] = 999
                send(msg)
            continue
        else:
            send(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32601,
                        "message": f"Method not found: {method}",
                    },
                }
            )
    # stdin EOF: the client's graceful terminate is in progress.
    # With the delay seam set, linger (SIGTERM handler likewise)
    # until the client's SIGKILL escalation reaps us.
    if TERM_DELAY_MS:
        mark_terminating()
        time.sleep(TERM_DELAY_MS / 1000)
        os._exit(0)


if __name__ == "__main__":
    main()
