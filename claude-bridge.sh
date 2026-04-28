#!/bin/bash
# Claude Code startup script for ollama-cloud.sh integration
# Usage: ./ollama-cloud.sh "<task description>"
set -e

export CLAUDE_MODEL="${CLAUDE_MODEL:-deepseek-v4-flash:cloud}"

# Pass through Home Assistant token if available (support both HA_TOKEN and HASS_TOKEN)
export HA_TOKEN="${HA_TOKEN:-${HASS_TOKEN:-}}"
export HASS_TOKEN="${HASS_TOKEN:-${HA_TOKEN:-}}"
export HASS_SERVER="${HASS_SERVER:-https://ha.gravyflex.ca}"

TASK="$1"

if [ -z "$TASK" ]; then
  echo "Usage: $0 <task>"
  exit 1
fi

# Run Claude Code with model and skip permissions flag.
# Explicitly instruct it not to use plan mode to ensure non-interactive execution.
STRICT_TASK="[NON-INTERACTIVE] Do NOT use EnterPlanMode or AskUserQuestion. Execute this task directly: $TASK"
ollama launch claude --model "$CLAUDE_MODEL" -- --dangerously-skip-permissions --print "$STRICT_TASK" < /dev/null 2>&1
