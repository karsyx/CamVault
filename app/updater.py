import asyncio
import json
import os
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import requests

from app.db import DATA_DIR, add_log, get_conn

CHECK_INTERVAL_SECONDS = 24 * 60 * 60  # 1x por dia
CHECK_CACHE_PATH = DATA_DIR / "update_check.json"
STATUS_PATH = DATA_DIR / "update_status.json"
TRIGGER_PATH = DATA_DIR / ".update_trigger.json"
TOKEN_TRIGGER_PATH = DATA_DIR / ".update_token"
INSTALLED_COMMIT_PATH = DATA_DIR / "installed_commit.txt"


def normalize_repo(raw: str) -> str:
    text = raw.strip()
    if not text:
        return ""
    m = re.search(r"github\.com[:/]([^/\s]+/[^/\s#?]+)", text, re.IGNORECASE)
    if m:
        text = m.group(1)
    text = text.strip("/")
    if text.endswith(".git"):
        text = text[:-4]
    if not re.match(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$", text):
        raise ValueError("Repositório inválido. Use o formato usuario/repositorio ou URL do GitHub.")
    return text


def _get_setting(key: str, default: str = "") -> str:
    try:
        with get_conn() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            if row and row["value"] is not None:
                return str(row["value"])
    except Exception:
        pass
    return default


def _set_setting(key: str, value: str) -> None:
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )


def get_installed_commit() -> str:
    if INSTALLED_COMMIT_PATH.exists():
        try:
            sha = INSTALLED_COMMIT_PATH.read_text(encoding="utf-8").strip()
            if sha:
                return sha
        except OSError:
            pass
    return _get_setting("installed_commit", "")


def get_update_config(include_token: bool = False) -> dict:
    repo = _get_setting("github_repo", "")
    branch = _get_setting("github_branch", "main") or "main"
    token = _get_setting("github_token", "")
    cfg = {
        "repo": repo,
        "branch": branch,
        "has_token": bool(token),
        "installed_commit": get_installed_commit(),
    }
    if include_token:
        cfg["token"] = token
    return cfg


def save_update_config(
    repo: str,
    branch: str = "main",
    token: Optional[str] = None,
    clear_token: bool = False,
) -> dict:
    clean_repo = normalize_repo(repo)
    clean_branch = (branch or "main").strip()
    if not re.match(r"^[A-Za-z0-9_./-]+$", clean_branch):
        raise ValueError("Nome de branch inválido.")
    _set_setting("github_repo", clean_repo)
    _set_setting("github_branch", clean_branch)
    if clear_token:
        _set_setting("github_token", "")
    elif token is not None and token.strip():
        _set_setting("github_token", token.strip())
    add_log("INFO", f"Configuração GitHub salva: {clean_repo or '(desativado)'} ({clean_branch})")
    return get_update_config()


def _read_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _write_json(path: Path, data: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        os.chmod(tmp, 0o666)
    except OSError:
        pass
    os.replace(tmp, path)


def _fetch_latest_via_atom(repo: str, branch: str) -> tuple[str, str, str, str]:
    url = f"https://github.com/{repo}/commits/{branch}.atom"
    r = requests.get(url, headers={"User-Agent": "CamVault-Updater"}, timeout=12)
    if r.status_code == 404:
        raise RuntimeError("Repositório ou branch não encontrado (se for privado, informe um Token GitHub).")
    if r.status_code != 200:
        raise RuntimeError(f"GitHub feed retornou HTTP {r.status_code}.")
    root = ET.fromstring(r.text)
    ns = {"a": "http://www.w3.org/2005/Atom"}
    entry = root.find("a:entry", ns)
    if entry is None:
        raise RuntimeError("Nenhum commit encontrado nessa branch.")
    entry_id = (entry.findtext("a:id", "", ns) or "").strip()
    m = re.search(r"([0-9a-f]{40})$", entry_id, re.IGNORECASE)
    remote_sha = m.group(1) if m else entry_id.rsplit("/", 1)[-1]
    message = (entry.findtext("a:title", "", ns) or "").strip().splitlines()[0].strip()[:160]
    commit_date = (entry.findtext("a:updated", "", ns) or "").strip()
    link_el = entry.find("a:link", ns)
    html_url = (link_el.attrib.get("href") if link_el is not None else "") or f"https://github.com/{repo}/commit/{remote_sha}"
    return remote_sha, message, commit_date, html_url


def _fetch_latest_via_api(repo: str, branch: str, token: str) -> tuple[str, str, str, str]:
    url = f"https://api.github.com/repos/{repo}/commits/{branch}"
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": "CamVault-Updater",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    r = requests.get(url, headers=headers, timeout=12)
    if r.status_code == 401:
        raise RuntimeError("Token GitHub inválido ou expirado (HTTP 401).")
    if r.status_code == 404:
        raise RuntimeError("Repositório ou branch não encontrado (se for privado, informe um Token GitHub).")
    if r.status_code != 200:
        raise RuntimeError(f"GitHub API retornou HTTP {r.status_code}.")
    data = r.json()
    remote_sha = str(data.get("sha") or "").strip()
    commit_info = data.get("commit") or {}
    message = str(commit_info.get("message") or "").splitlines()[0].strip()[:160]
    commit_date = str((commit_info.get("committer") or {}).get("date") or "")
    html_url = str(data.get("html_url") or f"https://github.com/{repo}")
    return remote_sha, message, commit_date, html_url


def _check_github_sync() -> dict:
    cfg = get_update_config(include_token=True)
    repo = cfg["repo"]
    branch = cfg["branch"]
    token = cfg["token"]
    installed = cfg["installed_commit"]
    now_iso = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")

    if not repo:
        result = {
            "configured": False,
            "update_available": False,
            "last_checked_at": now_iso,
            "error": "",
        }
        _write_json(CHECK_CACHE_PATH, result)
        return result

    try:
        if token:
            remote_sha, message, commit_date, html_url = _fetch_latest_via_api(repo, branch, token)
        else:
            # Public repos use Atom feed to avoid shared-IP (CGNAT) GitHub REST API 60 req/h limit
            remote_sha, message, commit_date, html_url = _fetch_latest_via_atom(repo, branch)

        prev = _read_json(CHECK_CACHE_PATH)
        update_available = bool(remote_sha and remote_sha != installed)

        result = {
            "configured": True,
            "repo": repo,
            "branch": branch,
            "installed_commit": installed,
            "remote_commit": remote_sha,
            "remote_short": remote_sha[:7],
            "remote_message": message,
            "remote_date": commit_date,
            "remote_url": html_url,
            "update_available": update_available,
            "last_checked_at": now_iso,
            "error": "",
        }
        _write_json(CHECK_CACHE_PATH, result)

        if update_available and prev.get("remote_commit") != remote_sha:
            add_log("INFO", f"Nova atualização disponível no GitHub: {remote_sha[:7]} — {message}")
        return result
    except Exception as exc:
        err_msg = str(exc)[:220]
        result = {
            "configured": True,
            "repo": repo,
            "branch": branch,
            "installed_commit": installed,
            "update_available": False,
            "last_checked_at": now_iso,
            "error": err_msg,
        }
        _write_json(CHECK_CACHE_PATH, result)
        add_log("WARN", f"Falha ao verificar atualização no GitHub: {err_msg}")
        return result


async def check_github_update() -> dict:
    return await asyncio.to_thread(_check_github_sync)


def get_update_summary() -> dict:
    cfg = get_update_config(include_token=False)
    check = _read_json(CHECK_CACHE_PATH)
    status = _read_json(STATUS_PATH)
    installed = cfg["installed_commit"]

    if check and check.get("remote_commit") and installed:
        check["installed_commit"] = installed
        check["update_available"] = (check["remote_commit"] != installed)

    return {
        "config": cfg,
        "check": check,
        "apply_status": status,
        "trigger_pending": TRIGGER_PATH.exists(),
    }


def trigger_host_update() -> dict:
    cfg = get_update_config(include_token=True)
    if not cfg["repo"]:
        raise ValueError("Configure o repositório do GitHub antes de atualizar.")
    if TRIGGER_PATH.exists():
        return {"ok": True, "already_pending": True}

    check = _read_json(CHECK_CACHE_PATH)
    now_iso = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    payload = {
        "repo": cfg["repo"],
        "branch": cfg["branch"],
        "target_commit": check.get("remote_commit", ""),
        "requested_at": now_iso,
    }
    if cfg["token"]:
        TOKEN_TRIGGER_PATH.write_text(cfg["token"], encoding="utf-8")
        try:
            os.chmod(TOKEN_TRIGGER_PATH, 0o600)
        except OSError:
            pass
    elif TOKEN_TRIGGER_PATH.exists():
        try:
            TOKEN_TRIGGER_PATH.unlink()
        except OSError:
            pass

    _write_json(
        STATUS_PATH,
        {
            "state": "queued",
            "message": "Atualização solicitada! O servidor iniciará o git pull + rebuild em até 1 minuto...",
            "updated_at": now_iso,
        },
    )
    _write_json(TRIGGER_PATH, payload)
    add_log("INFO", f"Atualização solicitada pelo app ({cfg['repo']}@{cfg['branch']}).")
    return {"ok": True, "already_pending": False}


class UpdateScheduler:
    def __init__(self) -> None:
        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()

    def start(self) -> None:
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _loop(self) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=15)
            return
        except asyncio.TimeoutError:
            pass

        while not self._stop.is_set():
            try:
                cfg = get_update_config()
                if cfg["repo"]:
                    await check_github_update()
            except Exception:
                pass
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=CHECK_INTERVAL_SECONDS)
            except asyncio.TimeoutError:
                continue
