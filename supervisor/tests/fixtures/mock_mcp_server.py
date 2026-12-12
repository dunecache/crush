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
import sys
import time

MODE = os.environ.get("MOCK_MCP_MODE", "normal")
LOG = os.environ.get("MOCK_MCP_LOG", "")
PIDFILE = os.environ.get("MOCK_MCP_PIDFILE", "")


def log(obj):
    if LOG:
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(obj) + "\n")


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def result(req_id, value):
    send({"jsonrpc": "2.0", "id": req_id, "result": value})


def main():
    if PIDFILE:
        with open(PIDFILE, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
    print("mock mcp server ready", file=sys.stderr, flush=True)
    if MODE == "slow-init":
        time.sleep(0.6)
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
                    },
                    "serverInfo": {"name": "mock", "version": "1.0.0"},
                },
            )
        elif method == "ping":
            result(req_id, {})
        elif method == "tools/list":
            result(
                req_id,
                {
                    "tools": [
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
                    ]
                },
            )
        elif method == "tools/call":
            name = params.get("name", "")
            arguments = params.get("arguments") or {}
            if name == "boom" and MODE == "die-on-call":
                sys.stdout.flush()
                sys.stderr.flush()
                os._exit(3)
            if name == "picture":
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


if __name__ == "__main__":
    main()
