#!/usr/bin/env python3
"""
FastAPI server that exposes Claude Code execution via HTTP POST.
Receives task descriptions and invokes the ollama-cloud.sh script.
Supports both synchronous (wait) and asynchronous (background) modes.

Usage:
    uvicorn claude_code_server:app --host 0.0.0.0 --port 6666
"""

import subprocess
import os
import uuid
import json
import logging
import asyncio
from datetime import datetime
from pathlib import Path
from typing import Optional, Dict

import httpx
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("claude-bridge")

app = FastAPI(title="Claude Code Bridge")

SCRIPT_DIR = Path(__file__).parent
CLOUD_SCRIPT = SCRIPT_DIR / "claude-bridge.sh"
TASKS_DIR = Path("/tmp/claude_bridge/tasks")
LOGS_DIR = SCRIPT_DIR / "logs"
TASKS_DIR.mkdir(parents=True, exist_ok=True)
LOGS_DIR.mkdir(parents=True, exist_ok=True)

# FIFO for Hermes to submit tasks without HTTP/SSH
FIFO_PATH = SCRIPT_DIR / "incoming.fifo"

DEFAULT_MODEL = "deepseek-v4-flash:cloud"  # Model used by ollama launch claude
BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")

class TaskRequest(BaseModel):
    task: str
    model: Optional[str] = None
    notify: bool = False  # If true, sends Telegram notification when done
    async_mode: bool = True # Default to async
    timeout: Optional[int] = None # Timeout in seconds
    callback_url: Optional[str] = None # URL to POST results to

class TaskResponse(BaseModel):
    task_id: str
    status: str
    message: str
    log_file: Optional[str] = None

class TaskResult(BaseModel):
    task_id: str
    status: str
    output: str
    error: Optional[str] = None
    returncode: int
    started_at: str
    finished_at: Optional[str] = None

# In-memory status tracking (will reset on restart, but results persist in TASKS_DIR)
task_status: Dict[str, str] = {}

# Limit concurrent Claude Code tasks to prevent OOM
# Each Claude process can consume 2-4GB+, so keep this low
MAX_CONCURRENT_TASKS = 2  # Reduced from 4 to prevent OOM issues
task_semaphore = None  # Will be initialized after event loop starts

# Memory limits disabled - Bun/JSC requires full address space and crashes with prlimit --as
# Machine has 16GB RAM, limited to 2 concurrent tasks via semaphore
USE_PRLIMIT = False

def get_semaphore():
    """Get or create the semaphore (must be called from async context)."""
    global task_semaphore
    if task_semaphore is None:
        task_semaphore = asyncio.Semaphore(MAX_CONCURRENT_TASKS)
    return task_semaphore

def create_fifo():
    """Create the FIFO for Hermes task submission if it doesn't exist."""
    if not FIFO_PATH.exists():
        os.mkfifo(str(FIFO_PATH))
        logger.info(f"Created FIFO at {FIFO_PATH}")
    FIFO_PATH.chmod(0o666)
    logger.info(f"FIFO ready at {FIFO_PATH}")


async def fifo_poller():
    """Background task: watch the FIFO for incoming task JSON, one JSON object per line.

    Each line should be a JSON object with at minimum a 'task' field.
    Optional fields: model, notify, timeout, callback_url.
    """
    loop = asyncio.get_event_loop()
    reader = None
    fd = None

    def close_fifo():
        nonlocal reader, fd
        if reader:
            try:
                loop.remove_reader(fd)
            except Exception:
                pass
            reader = None
        if fd is not None:
            try:
                os.close(fd)
            except Exception:
                pass
            fd = None

    def on_data():
        try:
            data = os.read(fd, 65536)
            if not data:
                # Writer closed; re-open to wait for next writer
                logger.debug("FIFO: writer closed, re-opening")
                close_fifo()
                open_fifo()
                return
            for raw in data.decode("utf-8", errors="replace").strip().split("\n"):
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    req = json.loads(raw)
                except json.JSONDecodeError as e:
                    logger.warning(f"FIFO: invalid JSON ({e}): {raw[:200]}")
                    continue
                task_desc = req.get("task") or req.get("goal")
                if not task_desc:
                    logger.warning(f"FIFO: missing task/goal field: {raw[:200]}")
                    continue
                task_id = str(uuid.uuid4())[:8]
                model = req.get("model", DEFAULT_MODEL)
                notify = req.get("notify", False)
                timeout = req.get("timeout", 600)
                callback_url = req.get("callback_url")
                logger.info(f"FIFO: submitted task {task_id}: {task_desc[:80]}...")
                asyncio.create_task(
                    execute_claude_code(task_id, task_desc, model, notify, timeout, callback_url)
                )
        except Exception as e:
            logger.error(f"FIFO: read error: {e}")

    def open_fifo():
        nonlocal reader, fd
        fd = os.open(str(FIFO_PATH), os.O_RDONLY | os.O_NONBLOCK)
        reader = loop.add_reader(fd, on_data)

    open_fifo()
    logger.info(f"FIFO watcher started on {FIFO_PATH}")

    # Keep the task alive indefinitely
    while True:
        await asyncio.sleep(3600)


def check_promtail() -> int:
    """Return 1 if promtail is running, 0 otherwise."""
    try:
        result = subprocess.run(
            ["pgrep", "-x", "promtail"],
            capture_output=True, timeout=5
        )
        return 1 if result.returncode == 0 else 0
    except Exception:
        return 0


def build_subprocess_command(script_path: Path, task: str) -> list:
    """Build subprocess command with memory constraints using prlimit.

    Uses prlimit to set RLIMIT_AS (virtual address space limit) which is
    more portable than systemd-run and doesn't require D-Bus.
    """
    if USE_PRLIMIT:
        # Use prlimit to constrain memory (4GB virtual memory limit)
        # prlimit is part of util-linux and available on most systems
        # Format: prlimit --as=<bytes> -- command [args]
        return [
            "prlimit",
            f"--as={MEMORY_MAX}",  # Limit virtual address space (RSS + swap)
            "--",
            str(script_path),
            task
        ]
    else:
        return [str(script_path), task]

async def send_telegram_notification(message: str):
    """Send a message to the configured Telegram bot."""
    if not BOT_TOKEN or not CHAT_ID:
        logger.warning("Telegram notification skipped: Token or Chat ID not set")
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {"chat_id": CHAT_ID, "text": message}

    try:
        async with httpx.AsyncClient() as client:
            await client.post(url, json=payload, timeout=10)
    except Exception as e:
        logger.error(f"Failed to send Telegram notification: {e}")

async def send_callback(url: str, task_data: dict):
    """Send a result callback to the specified URL."""
    try:
        async with httpx.AsyncClient() as client:
            # We don't want to fail the task if the callback fails
            await client.post(url, json=task_data, timeout=10)
    except Exception as e:
        logger.error(f"Failed to send callback to {url}: {e}")

async def execute_claude_code(task_id: str, task: str, model: str, notify: bool, timeout: int = 300, callback_url: Optional[str] = None):
    """Background task to run Claude Code and store results."""
    semaphore = get_semaphore()
    async with semaphore:
        return await _execute_claude_code_impl(task_id, task, model, notify, timeout, callback_url)

async def _execute_claude_code_impl(task_id: str, task: str, model: str, notify: bool, timeout: int = 1200, callback_url: Optional[str] = None):
    """Actual implementation of Claude Code execution."""
    task_status[task_id] = "starting"
    started_at = datetime.now().isoformat()
    log_file_path = LOGS_DIR / f"{task_id}.log"

    env = os.environ.copy()
    env["CLAUDE_MODEL"] = model

    logger.info(f"Starting task {task_id}: {task[:50]}...")

    # Write initial status to log file
    with open(log_file_path, "w") as f:
        f.write(f"--- Task {task_id} ---\n")
        f.write(f"Started at: {started_at}\n")
        f.write(f"Model: {model}\n")
        f.write(f"Task: {task}\n")
        f.write("---------------------\n\n")

    if notify:
        asyncio.create_task(send_telegram_notification(f"🚀 Claude Code Task {task_id} started with model {model}"))

    try:
        cmd = build_subprocess_command(CLOUD_SCRIPT, task)
        logger.info(f"Task {task_id}: Using {'prlimit with memory limits' if USE_PRLIMIT else 'direct subprocess'}")

        task_status[task_id] = "running"
        # Open log file for streaming output (append mode)
        with open(log_file_path, "a") as log_f:
            # Use asyncio.create_subprocess_exec for non-blocking execution
            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=log_f,
                stderr=log_f,
                env=env,
                stdin=asyncio.subprocess.DEVNULL # Avoid interactive hangs
            )

            try:
                # Wait for the process to complete with the specified timeout
                await asyncio.wait_for(
                    process.wait(),
                    timeout=timeout
                )
            except asyncio.TimeoutError:
                process.kill()
                await process.wait()
                log_f.write(f"\n[ERROR] Task {task_id} timed out after {timeout} seconds.\n")
                raise TimeoutError(f"Task {task_id} timed out after {timeout} seconds")

        # Read back the log for the final task data
        with open(log_file_path, "r") as log_f:
            output = log_f.read()

        finished_at = datetime.now().isoformat()
        status = "completed" if process.returncode == 0 else "failed"

        task_data = {
            "task_id": task_id,
            "task": task,
            "status": status,
            "output": output,
            "error": None if process.returncode == 0 else f"Process exited with {process.returncode}",
            "returncode": process.returncode,
            "started_at": started_at,
            "finished_at": finished_at,
            "log_file": str(log_file_path)
        }

        # Save to disk
        task_file = TASKS_DIR / f"{task_id}.json"
        with open(task_file, "w") as f:
            json.dump(task_data, f, indent=2)

        task_status[task_id] = status
        logger.info(f"Task {task_id} {status}")

        if callback_url:
            asyncio.create_task(send_callback(callback_url, task_data))

        if notify:
            status_emoji = "✅" if status == "completed" else "❌"
            summary = output[:500] + "..." if len(output) > 500 else output
            msg = f"{status_emoji} Claude Code Task {task_id} {status}:\n\n{summary}"
            asyncio.create_task(send_telegram_notification(msg))

        return task_data

    except Exception as e:
        logger.error(f"Task {task_id} exception: {e}")
        task_status[task_id] = "error"

        # Read partial output from log file if it exists
        partial_output = ""
        if log_file_path.exists():
            try:
                with open(log_file_path, "r") as f:
                    partial_output = f.read()
            except Exception:
                pass

        error_data = {
            "task_id": task_id,
            "status": "error",
            "error": str(e),
            "output": partial_output,
            "log_file": str(log_file_path) if log_file_path.exists() else None,
            "started_at": started_at
        }
        # Save error info
        with open(TASKS_DIR / f"{task_id}.json", "w") as f:
            json.dump(error_data, f, indent=2)

        if callback_url:
            asyncio.create_task(send_callback(callback_url, error_data))

        return error_data

@app.post("/claude-code")
@app.post("/async")
async def run_claude_code(request: TaskRequest, background_tasks: BackgroundTasks):
    """Execute a Claude Code task (supports both /claude-code and /async endpoints)."""
    if not CLOUD_SCRIPT.exists():
        raise HTTPException(status_code=500, detail=f"Script not found: {CLOUD_SCRIPT}")

    task_id = str(uuid.uuid4())[:8]
    model = request.model or DEFAULT_MODEL
    task_status[task_id] = "pending"
    # Set default timeout for sync mode if not provided
    timeout = request.timeout or 600

    if request.async_mode:
        background_tasks.add_task(execute_claude_code, task_id, request.task, model, request.notify, timeout, request.callback_url)
        return {
            "task_id": task_id,
            "status": "pending",
            "message": f"Task submitted and waiting in queue with model {model}",
            "log_file": str(LOGS_DIR / f"{task_id}.log")
        }
    else:
        # Synchronous execution - wait for the task to complete
        logger.info(f"Sync task requested: {task_id}")
        # We call execute_claude_code directly (which handles the semaphore)
        result = await execute_claude_code(task_id, request.task, model, request.notify, timeout, request.callback_url)
        return result

@app.get("/tasks/{task_id}")
def get_task_status(task_id: str):
    """Retrieve status and results of a task."""
    task_file = TASKS_DIR / f"{task_id}.json"

    if task_file.exists():
        with open(task_file, "r") as f:
            return json.load(f)

    status = task_status.get(task_id, "not_found")
    log_file_path = LOGS_DIR / f"{task_id}.log"

    response = {"task_id": task_id, "status": status}
    if log_file_path.exists():
        response["log_file"] = str(log_file_path)
        # Optionally, read the last few lines of the log
        try:
            with open(log_file_path, "r") as f:
                content = f.read()
                response["preview"] = content[-1000:] # Last 1000 chars
        except:
            pass

    return response

@app.get("/health")
def health_check():
    """Health check endpoint."""
    return {
        "status": "ok",
        "script": str(CLOUD_SCRIPT),
        "model": DEFAULT_MODEL,
        "tasks_completed": len(list(TASKS_DIR.glob("*.json"))),
        "max_concurrent_tasks": MAX_CONCURRENT_TASKS,
        "fifo_path": str(FIFO_PATH),
        "fifo_exists": FIFO_PATH.exists(),
        "promtail_running": bool(check_promtail()),
    }

@app.on_event("startup")
async def startup():
    """Initialize FIFO and start background poller on server start."""
    create_fifo()
    asyncio.create_task(fifo_poller())


@app.get("/logs/{filename:path}")
def read_log(filename: str):
    """Read a log file from the logs directory.

    Path traversal is blocked — only files directly inside LOGS_DIR are served.
    """
    # Block path traversal
    if ".." in filename or filename.startswith("/"):
        raise HTTPException(status_code=400, detail="Invalid path")
    file_path = LOGS_DIR / filename
    if not file_path.exists() or not file_path.is_file():
        raise HTTPException(status_code=404, detail="Log file not found")
    # Only serve .log files
    if file_path.suffix != ".log":
        raise HTTPException(status_code=403, detail="Only .log files are accessible")
    try:
        content = file_path.read_text(encoding="utf-8", errors="replace")
        return {"filename": filename, "size": len(content), "content": content}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/metrics")
def metrics():
    """Prometheus-style metrics endpoint for monitoring and alerting."""
    completed = len(list(TASKS_DIR.glob("*.json")))
    running_count = sum(1 for s in task_status.values() if s == "running")
    pending_count = sum(1 for s in task_status.values() if s in ("pending", "starting"))
    failed_count = len([
        p for p in TASKS_DIR.glob("*.json")
        if json.load(p.open()).get("status") == "failed"
    ])
    promtail = check_promtail()

    lines = [
        "# HELP claude_tasks_total Total completed tasks (from result files)",
        "# TYPE claude_tasks_total counter",
        f'claude_tasks_total{{status="completed"}} {completed}',
        f'claude_tasks_total{{status="failed"}} {failed_count}',
        "# HELP claude_tasks_in_queue Tasks currently pending or starting",
        "# TYPE claude_tasks_in_queue gauge",
        f"claude_tasks_in_queue {pending_count}",
        "# HELP claude_tasks_running Tasks currently executing",
        "# TYPE claude_tasks_running gauge",
        f"claude_tasks_running {running_count}",
        "# HELP claude_promtail_running Whether promtail is running (1=yes, 0=no)",
        "# TYPE claude_promtail_running gauge",
        f"claude_promtail_running {promtail}",
        "# HELP claude_max_concurrent_tasks Maximum concurrent task limit",
        "# TYPE claude_max_concurrent_tasks gauge",
        f"claude_max_concurrent_tasks {MAX_CONCURRENT_TASKS}",
    ]
    return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; charset=utf-8")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=6666)
