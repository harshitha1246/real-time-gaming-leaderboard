#!/usr/bin/env bash
set -euo pipefail

PLAYER_ID="${1:-}"

if [ -z "$PLAYER_ID" ]; then
  echo "Usage: $0 <player_id>"
  exit 1
fi

node "$(dirname "$0")/simulate-bot.js" "$PLAYER_ID"
