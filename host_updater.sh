#!/usr/bin/env bash
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_DIR="${APP_DIR}/data"
TRIGGER_FILE="${DATA_DIR}/.update_trigger.json"
TOKEN_FILE="${DATA_DIR}/.update_token"
STATUS_FILE="${DATA_DIR}/update_status.json"
COMMIT_FILE="${DATA_DIR}/installed_commit.txt"
LOCK_FILE="/tmp/camvault_updater.lock"

# Fast exit when no update was requested
[ -f "${TRIGGER_FILE}" ] || exit 0

exec 9>"${LOCK_FILE}"
flock -n 9 || exit 0

# Re-check inside lock
[ -f "${TRIGGER_FILE}" ] || exit 0

write_status() {
  local state="$1"
  local msg="$2"
  local commit="${3:-}"
  local progress="${4:-0}"
  python3 - "$STATUS_FILE" "$state" "$msg" "$commit" "$progress" <<'PY'
import json, os, sys, datetime
path, state, msg, commit, progress = sys.argv[1:6]
data = {
    "state": state,
    "message": msg,
    "commit": commit,
    "progress": int(progress),
    "updated_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
}
tmp = f"{path}.tmp.{os.getpid()}"
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False, indent=2)
os.chmod(tmp, 0o666)
os.replace(tmp, path)
PY
}

REPO="$(python3 -c "import json; d=json.load(open('${TRIGGER_FILE}')); print(d.get('repo','').strip())")"
BRANCH="$(python3 -c "import json; d=json.load(open('${TRIGGER_FILE}')); print(d.get('branch','main').strip() or 'main')")"
TOKEN=""
if [ -f "${TOKEN_FILE}" ]; then
  TOKEN="$(cat "${TOKEN_FILE}" | tr -d '\r\n')"
  rm -f "${TOKEN_FILE}"
fi
rm -f "${TRIGGER_FILE}"

if [ -z "${REPO}" ]; then
  write_status "error" "GitHub repository missing in update trigger."
  exit 1
fi

write_status "downloading" "Downloading update from ${REPO}@${BRANCH}..." "" 30

cd "${APP_DIR}"

# Preserve server-specific docker-compose.yml (custom volume paths)
COMPOSE_BAK="/tmp/camvault_compose_bak.$$"
if [ -f "${APP_DIR}/docker-compose.yml" ]; then
  cp -a "${APP_DIR}/docker-compose.yml" "${COMPOSE_BAK}"
fi

cleanup() {
  if [ -f "${COMPOSE_BAK}" ]; then
    cp -a "${COMPOSE_BAK}" "${APP_DIR}/docker-compose.yml"
    rm -f "${COMPOSE_BAK}"
  fi
}
trap cleanup EXIT

if [ ! -d "${APP_DIR}/.git" ]; then
  git init -q
fi

CLEAN_URL="https://github.com/${REPO}.git"
if [ -n "${TOKEN}" ]; then
  AUTH_URL="https://x-access-token:${TOKEN}@github.com/${REPO}.git"
else
  AUTH_URL="${CLEAN_URL}"
fi

if ! git fetch --depth 1 "${AUTH_URL}" "${BRANCH}" 2>/tmp/camvault_git_err.$$; then
  ERR="$(tail -c 260 /tmp/camvault_git_err.$$ | tr '\n' ' ')"
  rm -f /tmp/camvault_git_err.$$
  write_status "error" "git fetch failed: ${ERR}"
  exit 1
fi
rm -f /tmp/camvault_git_err.$$

# Keep clean URL (never persist token in .git/config)
if git remote get-url origin >/dev/null 2>&1; then
  git remote set-url origin "${CLEAN_URL}"
else
  git remote add origin "${CLEAN_URL}"
fi

git reset --hard FETCH_HEAD
NEW_COMMIT="$(git rev-parse HEAD)"

# Restore server docker-compose.yml before rebuilding
if [ -f "${COMPOSE_BAK}" ]; then
  cp -a "${COMPOSE_BAK}" "${APP_DIR}/docker-compose.yml"
  rm -f "${COMPOSE_BAK}"
fi

printf '%s\n' "${NEW_COMMIT}" > "${COMMIT_FILE}.tmp.$$"
chmod 666 "${COMMIT_FILE}.tmp.$$"
mv -f "${COMMIT_FILE}.tmp.$$" "${COMMIT_FILE}"
write_status "installing" "Installing & building Docker image (${NEW_COMMIT:0:7})..." "${NEW_COMMIT}" 60

if ! docker compose build >/tmp/camvault_build_err.$$ 2>&1; then
  ERR="$(tail -c 260 /tmp/camvault_build_err.$$ | tr '\n' ' ')"
  rm -f /tmp/camvault_build_err.$$
  write_status "error" "docker compose build failed: ${ERR}" "${NEW_COMMIT}" 0
  exit 1
fi
rm -f /tmp/camvault_build_err.$$

write_status "restarting" "Restarting CamVault container (${NEW_COMMIT:0:7})..." "${NEW_COMMIT}" 88

if ! docker compose up -d >/tmp/camvault_up_err.$$ 2>&1; then
  ERR="$(tail -c 260 /tmp/camvault_up_err.$$ | tr '\n' ' ')"
  rm -f /tmp/camvault_up_err.$$
  write_status "error" "docker compose up failed: ${ERR}" "${NEW_COMMIT}" 0
  exit 1
fi
rm -f /tmp/camvault_up_err.$$

write_status "done" "Successfully updated to ${NEW_COMMIT:0:7}!" "${NEW_COMMIT}" 100
