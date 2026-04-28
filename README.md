# Claude Code Bridge

FastAPI server that exposes [Claude Code](https://docs.anthropic.com/en/docs/claude-code/overview) execution via HTTP and a FIFO interface. Accepts task descriptions, runs them as background processes, and stores results for retrieval.

## Features

- **HTTP API** — submit tasks via POST, check status/results via GET
- **FIFO interface** — write JSON to a named pipe for SSH-less task submission
- **Prometheus metrics** — task counts, queue depth, process health
- **Log streaming** — full task logs available via HTTP
- **Concurrency control** — semaphore-limited to prevent OOM (default: 2 concurrent tasks)
- **Telegram notifications** — optional completion alerts

## Quick Start

```bash
# Install dependencies
pip install fastapi uvicorn httpx pydantic

# Configure (optional)
cp .env.example .env
# Edit .env with your tokens

# Run
uvicorn claude_code_server:app --host 0.0.0.0 --port 6666
```

## API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Health check (includes FIFO and promtail status) |
| `/claude-code` | POST | Submit a task (async by default) |
| `/async` | POST | Submit a task (alias) |
| `/tasks/{task_id}` | GET | Get task result |
| `/logs/{filename}` | GET | Read a log file |
| `/metrics` | GET | Prometheus metrics |

### Submit a Task

```json
POST /claude-code
{
  "task": "Refactor the auth module",
  "model": "claude-sonnet-4-20250514",
  "async_mode": true,
  "timeout": 600,
  "notify": false
}
```

Returns a `task_id`. Poll `/tasks/{task_id}` until status is `completed` or `failed`.

### FIFO Submission

Write a JSON line to `incoming.fifo` in the project root:

```bash
echo '{"task": "check disk usage", "notify": true}' > incoming.fifo
```

The FIFO is created automatically on server start.

## Systemd Service

```ini
[Unit]
Description=Claude Code FastAPI Bridge
After=network.target

[Service]
Type=simple
WorkingDirectory=/path/to/claude-code-bridge
ExecStart=/usr/bin/uvicorn claude_code_server:app --host 0.0.0.0 --port 6666
EnvironmentFile=/path/to/claude-code-bridge/.env
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

## Requirements

- Python 3.11+
- Claude Code CLI (`pip install claude-code` or Anthropic-provided package)

## License

MIT
