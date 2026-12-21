#!/usr/bin/env bash
# Probes Responses API background completion windows the way Codex uses them.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: probe-background.sh [run|cancel] [--help]

Submits a non-streaming background request with a completion window, as Codex
does for the background-2h and background-8h service tiers.

Commands:
  run     (default) Submit, poll until the response finishes, then submit a
          follow-up under the same continuation ID and report its latency.
  cancel  Submit, cancel the response, and poll until it reports cancelled.

Environment:
  OPENAI_API_KEY    Required. API key sent as a bearer token.
  OPENAI_BASE_URL   API root including /v1 (default https://api.openai.com/v1).
  MODEL             Model to request (default gpt-5-mini).
  WINDOW            Completion window: 2h or 8h (default 2h).
  CONTINUATION_ID   Continuation ID (default: random per run). Reuse one to
                    measure follow-up latency without the first-response wait.
  PROMPT            Input text (default: a short arithmetic question).
  MAX_POLL_SECONDS  Longest delay between polls (default 60).

Examples:
  OPENAI_API_KEY=sk-... scripts/probe-background.sh
  WINDOW=8h CONTINUATION_ID=probe-1 OPENAI_API_KEY=sk-... scripts/probe-background.sh run
  OPENAI_BASE_URL=http://127.0.0.1:8080/v1 OPENAI_API_KEY=test scripts/probe-background.sh cancel

Output is one line per event on stdout; errors go to stderr. Exit status is 0
when the probe finished, 1 on an API or response error, 2 on a usage error.
EOF
}

die() {
  echo "error: $1" >&2
  exit "${2:-1}"
}

command="run"
for arg in "$@"; do
  case "$arg" in
    -h | --help) usage; exit 0 ;;
    run | cancel) command="$arg" ;;
    *) die "unknown argument '$arg' (try --help)" 2 ;;
  esac
done

for tool in curl jq; do
  command -v "$tool" >/dev/null || die "$tool is required" 2
done
[[ -n "${OPENAI_API_KEY:-}" ]] || die "set OPENAI_API_KEY (try --help)" 2
base_url="${OPENAI_BASE_URL:-https://api.openai.com/v1}"
base_url="${base_url%/}"
model="${MODEL:-gpt-5-mini}"
window="${WINDOW:-2h}"
[[ "$window" == "2h" || "$window" == "8h" ]] || die "WINDOW must be 2h or 8h, got '$window'" 2
continuation_id="${CONTINUATION_ID:-probe-$(date +%s)-$RANDOM$RANDOM}"
prompt="${PROMPT:-What is 17 * 23? Answer with the number only.}"
max_poll="${MAX_POLL_SECONDS:-60}"
[[ "$max_poll" =~ ^[0-9]+$ && "$max_poll" -ge 1 ]] || die "MAX_POLL_SECONDS must be a positive integer" 2

body_file="$(mktemp)"
trap 'rm -f "$body_file" "$body_file.final"' EXIT

# api METHOD PATH [JSON_BODY]: prints the response body, fails on HTTP errors.
api() {
  local method="$1" path="$2" data="${3:-}" status
  local args=(-sS -X "$method" -o "$body_file" -w '%{http_code}'
    -H "Authorization: Bearer $OPENAI_API_KEY" -H "Accept: application/json")
  if [[ -n "$data" ]]; then
    args+=(-H "Content-Type: application/json" --data-binary "$data")
  fi
  status="$(curl "${args[@]}" "$base_url$path")" || die "request to $base_url$path failed"
  if [[ "$status" != 2* ]]; then
    local message
    message="$(jq -r '.error.message? // empty' "$body_file" 2>/dev/null || true)"
    die "HTTP $status from $method $path: ${message:-$(head -c 500 "$body_file")}"
  fi
  cat "$body_file"
}

now() { date +%s; }

clock() {
  local seconds="$1"
  printf '%d:%02d:%02d' $((seconds / 3600)) $((seconds % 3600 / 60)) $((seconds % 60))
}

submit() {
  local payload
  payload="$(jq -n --arg model "$model" --arg input "$1" --arg window "$window" \
    --arg continuation "$continuation_id" '{
      model: $model, input: $input, store: false, stream: false,
      background: true, service_tier: "default",
      background_options: {completion_window: $window, continuation_id: $continuation}
    }')"
  api POST /responses "$payload"
}

# poll ID STARTED: polls with backoff until the response leaves queued/in_progress.
poll() {
  local id="$1" started="$2" delay=2 response status
  while true; do
    response="$(api GET "/responses/$id")"
    status="$(jq -r '.status // "unknown"' <<<"$response")"
    echo "status=$status id=$id elapsed=$(clock $(($(now) - started)))"
    case "$status" in
      queued | in_progress) ;;
      *) printf '%s' "$response" >"$body_file.final"; return 0 ;;
    esac
    sleep "$delay"
    delay=$((delay * 2 > max_poll ? max_poll : delay * 2))
  done
}

# finish LABEL PROMPT: submits, polls, and reports the result. Prints the latency last.
finish() {
  local label="$1" started response id status
  started="$(now)"
  response="$(submit "$2")"
  id="$(jq -r '.id // empty' <<<"$response")"
  [[ -n "$id" ]] || die "submission returned no response id: $response"
  echo "$label: submitted id=$id status=$(jq -r .status <<<"$response") window=$window continuation_id=$continuation_id"
  poll "$id" "$started"
  status="$(jq -r .status "$body_file.final")"
  local text
  text="$(jq -r '[.output[]? | select(.type == "message") | .content[]? | select(.type == "output_text") | .text] | join(" ") | .[0:200]' "$body_file.final")"
  rm -f "$body_file.final"
  echo "$label: finished status=$status latency=$(clock $(($(now) - started))) output=${text:-<none>}"
  [[ "$status" == "completed" ]] || die "$label response ended with status $status"
}

case "$command" in
  run)
    finish first "$prompt"
    finish follow-up "Now add 1 to that number. Answer with the number only."
    ;;
  cancel)
    started="$(now)"
    response="$(submit "$prompt")"
    id="$(jq -r '.id // empty' <<<"$response")"
    [[ -n "$id" ]] || die "submission returned no response id: $response"
    echo "cancel: submitted id=$id status=$(jq -r .status <<<"$response")"
    response="$(api POST "/responses/$id/cancel")"
    echo "cancel: requested status=$(jq -r '.status // "unknown"' <<<"$response")"
    poll "$id" "$started"
    status="$(jq -r .status "$body_file.final")"
    rm -f "$body_file.final"
    [[ "$status" == "cancelled" ]] || die "expected cancelled, got $status"
    echo "cancel: confirmed status=cancelled"
    ;;
esac
