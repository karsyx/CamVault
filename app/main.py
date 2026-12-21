import asyncio
import hashlib
import hmac
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urljoin

import requests
from curl_cffi.requests import AsyncSession as CffiAsyncSession
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from pydantic import BaseModel

from app.db import add_log, get_conn, init_db
from app.recorder import (
    COOKIES_PATH,
    MAX_CONCURRENT_RECORDINGS,
    POLL_INTERVAL_SECONDS,
    THUMBS_DIR,
    RecorderManager,
    free_disk_info,
    generate_video_thumb,
    get_min_free_gb,
    is_low_disk,
    is_recordings_paused,
    normalize_username,
)
from app.updater import (
    UpdateScheduler,
    check_github_update,
    get_update_summary,
    save_update_config,
    trigger_host_update,
)

DEFAULT_APP_PASSWORD = os.environ.get("APP_PASSWORD", "camvault123")
SESSION_COOKIE = "camvault_session"
STATIC_DIR = Path(__file__).parent / "static"

manager = RecorderManager()
update_scheduler = UpdateScheduler()
cffi_session: Optional[CffiAsyncSession] = None


def _proxy_wrap(abs_url: str) -> str:
    return f"http://127.0.0.1:8000/internal/hls-proxy?url={quote(abs_url, safe='')}"


def _rewrite_m3u8(text: str, base_url: str) -> str:
    out_lines: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            out_lines.append(raw)
            continue
        if line.startswith("#"):
            # Rewrite URI="..." attributes inside HLS tags (#EXT-X-MAP, #EXT-X-PART, etc.)
            rewritten = re.sub(
                r'URI="([^"]+)"',
                lambda m: f'URI="{_proxy_wrap(urljoin(base_url, m.group(1)))}"',
                line,
            )
            out_lines.append(rewritten)
        else:
            out_lines.append(_proxy_wrap(urljoin(base_url, line)))
    return "\n".join(out_lines) + "\n"


def _get_active_password() -> str:
    try:
        with get_conn() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key='app_password'").fetchone()
            if row and row["value"] is not None:
                return row["value"]
    except Exception:
        pass
    return DEFAULT_APP_PASSWORD


def _sign_token(password: Optional[str] = None) -> str:
    pwd = _get_active_password() if password is None else password
    key = hashlib.sha256(f"camvault:{pwd}".encode()).digest()
    return hmac.new(key, b"authenticated", hashlib.sha256).hexdigest()


def _is_authenticated(request: Request) -> bool:
    pwd = _get_active_password()
    if not pwd:
        return True
    token = request.cookies.get(SESSION_COOKIE, "")
    return bool(token) and hmac.compare_digest(token, _sign_token(pwd))


def require_auth(request: Request) -> None:
    if not _is_authenticated(request):
        raise HTTPException(status_code=401, detail="Não autenticado.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global cffi_session
    init_db()
    add_log("INFO", "CamVault iniciado.")
    cffi_session = CffiAsyncSession(impersonate="chrome", timeout=20)
    manager.start()
    update_scheduler.start()
    try:
        yield
    finally:
        await update_scheduler.stop()
        await manager.shutdown()
        if cffi_session is not None:
            await cffi_session.close()
            cffi_session = None


app = FastAPI(title="CamVault", lifespan=lifespan)


class LoginPayload(BaseModel):
    password: str


class ChannelCreate(BaseModel):
    username: str
    max_height: int = 0
    favorite: bool = False


class DiskLimitPayload(BaseModel):
    min_free_gb: float = 10.0


class PausePayload(BaseModel):
    paused: bool


class UpdateConfigPayload(BaseModel):
    repo: str = ""
    branch: str = "main"
    token: Optional[str] = None
    clear_token: bool = False


class ChannelImportItem(BaseModel):
    username: str
    max_height: int = 720
    favorite: bool = False


class ChannelImportPayload(BaseModel):
    channels: list[ChannelImportItem]


class ChannelUpdate(BaseModel):
    favorite: Optional[bool] = None
    max_height: Optional[int] = None


class CookiesPayload(BaseModel):
    cookies: str = ""


class PasswordChangePayload(BaseModel):
    current_password: str
    new_password: str


class BulkDeletePayload(BaseModel):
    ids: list[int]


class TrimPayload(BaseModel):
    start_time: str
    end_time: str


class RecordingUpdate(BaseModel):
    display_name: Optional[str] = None
    favorite: Optional[bool] = None


def _parse_time_to_seconds(raw: str) -> float:
    text = raw.strip()
    if not text:
        raise ValueError("Tempo vazio.")
    if re.match(r"^\d+(\.\d+)?$", text):
        return float(text)
    parts = text.split(":")
    if len(parts) not in (2, 3):
        raise ValueError("Use o formato HH:MM:SS, MM:SS ou segundos.")
    try:
        nums = [float(p) for p in parts]
    except ValueError:
        raise ValueError("Formato de tempo inválido.")
    if any(n < 0 for n in nums):
        raise ValueError("Tempo não pode ser negativo.")
    if len(nums) == 2:
        return nums[0] * 60 + nums[1]
    return nums[0] * 3600 + nums[1] * 60 + nums[2]


def _fmt_tag(sec: float) -> str:
    s = max(0, int(round(sec)))
    h, rem = divmod(s, 3600)
    m, sec_rem = divmod(rem, 60)
    return f"{h:02d}h{m:02d}m{sec_rem:02d}s" if h else f"{m:02d}m{sec_rem:02d}s"


_last_proxy_err_log: dict[int, float] = {}


@app.get("/internal/hls-proxy")
async def internal_hls_proxy(url: str, request: Request):
    client_host = request.client.host if request.client else ""
    if client_host not in ("127.0.0.1", "::1", "localhost"):
        raise HTTPException(status_code=403, detail="Forbidden")
    if not url.startswith(("http://", "https://")) or cffi_session is None:
        raise HTTPException(status_code=400, detail="Invalid URL")
    try:
        r = await cffi_session.get(
            url,
            headers={"Referer": "https://chaturbate.com/", "Origin": "https://chaturbate.com"},
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc)[:200])

    if r.status_code != 200:
        now = time.monotonic()
        if now - _last_proxy_err_log.get(r.status_code, 0) > 30:
            _last_proxy_err_log[r.status_code] = now
            add_log("WARN", f"Proxy HLS recebeu HTTP {r.status_code} de {url[:120]}")
        return Response(content=r.content, status_code=r.status_code)

    ctype = r.headers.get("content-type", "application/octet-stream")
    if ".m3u8" in url.lower() or "mpegurl" in ctype.lower() or r.content.startswith(b"#EXTM3U"):
        rewritten = _rewrite_m3u8(r.text, url)
        return Response(content=rewritten, status_code=200, media_type="application/vnd.apple.mpegurl")

    return Response(content=r.content, status_code=200, media_type=ctype)


@app.get("/api/health")
def health():
    return {"ok": True, "active_recordings": len(manager.active_jobs)}


@app.get("/api/auth/status")
def auth_status(request: Request):
    return {"authenticated": _is_authenticated(request), "password_required": bool(_get_active_password())}


@app.post("/api/login")
def login(payload: LoginPayload, response: Response):
    pwd = _get_active_password()
    if pwd and not hmac.compare_digest(payload.password, pwd):
        raise HTTPException(status_code=401, detail="Senha incorreta.")
    response.set_cookie(
        key=SESSION_COOKIE,
        value=_sign_token(pwd),
        httponly=True,
        samesite="lax",
        max_age=60 * 60 * 24 * 30,
    )
    return {"ok": True}


@app.post("/api/logout")
def logout(response: Response):
    response.delete_cookie(SESSION_COOKIE)
    return {"ok": True}


@app.get("/api/status", dependencies=[Depends(require_auth)])
def system_status():
    low_disk, disk, min_gb = is_low_disk()
    upd = get_update_summary()
    chk = upd.get("check") or {}
    ap = upd.get("apply_status") or {}
    return {
        "disk": disk,
        "min_free_gb": min_gb,
        "low_disk": low_disk,
        "paused": is_recordings_paused(),
        "active_recordings": len(manager.active_jobs),
        "max_concurrent": MAX_CONCURRENT_RECORDINGS,
        "poll_interval_seconds": POLL_INTERVAL_SECONDS,
        "has_cookies": COOKIES_PATH.exists() and COOKIES_PATH.stat().st_size > 0,
        "update": {
            "configured": bool(upd["config"].get("repo")),
            "update_available": bool(chk.get("update_available")),
            "remote_short": chk.get("remote_short", ""),
            "remote_message": chk.get("remote_message", ""),
            "remote_url": chk.get("remote_url", ""),
            "apply_state": ap.get("state", ""),
            "apply_message": ap.get("message", ""),
            "trigger_pending": bool(upd.get("trigger_pending")),
        },
    }


@app.get("/api/updates", dependencies=[Depends(require_auth)])
def get_updates():
    return get_update_summary()


@app.post("/api/updates/config", dependencies=[Depends(require_auth)])
async def set_updates_config(payload: UpdateConfigPayload):
    try:
        cfg = save_update_config(
            repo=payload.repo,
            branch=payload.branch,
            token=payload.token,
            clear_token=payload.clear_token,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    check = await check_github_update() if cfg["repo"] else {}
    return {"ok": True, "config": cfg, "check": check}


@app.post("/api/updates/check", dependencies=[Depends(require_auth)])
async def run_update_check():
    check = await check_github_update()
    return {"ok": True, "check": check, "summary": get_update_summary()}


@app.post("/api/updates/apply", dependencies=[Depends(require_auth)])
def apply_update():
    if len(manager.active_jobs) > 0:
        raise HTTPException(
            status_code=409,
            detail="Há gravação(ões) em andamento. Ative 'Pausar tudo' no topo antes de atualizar.",
        )
    try:
        res = trigger_host_update()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return res


@app.post("/api/settings/pause", dependencies=[Depends(require_auth)])
async def set_recordings_paused(payload: PausePayload):
    paused = bool(payload.paused)
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('recordings_paused', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            ("1" if paused else "0",),
        )
    stopped = 0
    if paused:
        for cid in list(manager.active_jobs.keys()):
            await manager.stop_channel(cid, manual=False)
            stopped += 1
        add_log("WARN", f"Modo pausa ativado — {stopped} gravação(ões) interrompida(s).")
    else:
        add_log("INFO", "Modo pausa desativado — gravações liberadas.")
    return {"ok": True, "paused": paused, "stopped": stopped}


@app.post("/api/settings/disk", dependencies=[Depends(require_auth)])
def save_disk_limit(payload: DiskLimitPayload):
    val = round(max(0.0, min(500.0, float(payload.min_free_gb))), 1)
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('min_free_gb', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(val),),
        )
    add_log("INFO", f"Limite mínimo de disco livre alterado para {val:.1f} GB.")
    return {"ok": True, "min_free_gb": val}


@app.get("/api/stats/storage", dependencies=[Depends(require_auth)])
def storage_stats():
    with get_conn() as conn:
        rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT username,
                       COUNT(*) AS video_count,
                       COALESCE(SUM(size_bytes), 0) AS total_bytes,
                       COALESCE(SUM(duration_seconds), 0) AS total_duration
                FROM recordings
                WHERE status = 'ready'
                GROUP BY username
                ORDER BY total_bytes DESC
                """
            ).fetchall()
        ]
    grand_total = sum(r["total_bytes"] for r in rows)
    for r in rows:
        r["percent"] = round((r["total_bytes"] / grand_total) * 100, 1) if grand_total else 0.0
    return {"channels": rows, "total_bytes": grand_total, "disk": free_disk_info()}


@app.get("/api/channels/export", dependencies=[Depends(require_auth)])
def export_channels():
    with get_conn() as conn:
        rows = [
            {
                "username": r["username"],
                "max_height": r["max_height"],
                "favorite": bool(r["favorite"]),
            }
            for r in conn.execute("SELECT username, max_height, favorite FROM channels ORDER BY favorite DESC, username ASC").fetchall()
        ]
    return {"version": 1, "channels": rows}


@app.post("/api/channels/import", dependencies=[Depends(require_auth)])
def import_channels(payload: ChannelImportPayload):
    added = 0
    updated = 0
    skipped = 0
    with get_conn() as conn:
        for item in payload.channels:
            try:
                uname = normalize_username(item.username)
            except ValueError:
                skipped += 1
                continue
            max_h = max(0, int(item.max_height))
            fav = 1 if item.favorite else 0
            existing = conn.execute("SELECT id FROM channels WHERE username=?", (uname,)).fetchone()
            if existing:
                conn.execute(
                    "UPDATE channels SET max_height=?, favorite=? WHERE id=?",
                    (max_h, fav, existing["id"]),
                )
                updated += 1
            else:
                conn.execute(
                    "INSERT INTO channels (username, enabled, favorite, max_height) VALUES (?, 1, ?, ?)",
                    (uname, fav, max_h),
                )
                added += 1
    add_log("INFO", f"Importação de canais: {added} adicionado(s), {updated} atualizado(s), {skipped} ignorado(s).")
    return {"ok": True, "added": added, "updated": updated, "skipped": skipped}


@app.get("/api/channels", dependencies=[Depends(require_auth)])
def list_channels():
    with get_conn() as conn:
        channels = [
            dict(r)
            for r in conn.execute(
                """
                SELECT c.*,
                  (SELECT COUNT(*) FROM recordings r WHERE r.channel_id = c.id AND r.status = 'ready') AS video_count,
                  (SELECT COALESCE(SUM(size_bytes), 0) FROM recordings r WHERE r.channel_id = c.id AND r.status = 'ready') AS total_bytes,
                  (SELECT size_bytes FROM recordings r WHERE r.channel_id = c.id AND r.status = 'recording' ORDER BY r.id DESC LIMIT 1) AS live_bytes,
                  (SELECT duration_seconds FROM recordings r WHERE r.channel_id = c.id AND r.status = 'recording' ORDER BY r.id DESC LIMIT 1) AS live_duration
                FROM channels c
                ORDER BY
                  CASE c.status WHEN 'recording' THEN 0 WHEN 'online' THEN 1 WHEN 'private' THEN 2 ELSE 3 END,
                  c.username ASC
                """
            ).fetchall()
        ]
    for ch in channels:
        if ch["id"] in manager.active_jobs:
            ch["status"] = "recording"
    return {"channels": channels}


@app.post("/api/channels", dependencies=[Depends(require_auth)])
async def add_channel(payload: ChannelCreate):
    try:
        username = normalize_username(payload.username)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    max_h = max(0, int(payload.max_height))
    is_fav = bool(payload.favorite)

    with get_conn() as conn:
        existing = conn.execute("SELECT id, favorite, max_height FROM channels WHERE username=?", (username,)).fetchone()
        if existing:
            if is_fav and not existing["favorite"]:
                conn.execute("UPDATE channels SET favorite=1 WHERE id=?", (existing["id"],))
                channel_id = existing["id"]
                max_h = existing["max_height"]
            else:
                raise HTTPException(status_code=409, detail="Canal já cadastrado.")
        else:
            cur = conn.execute(
                "INSERT INTO channels (username, enabled, favorite, max_height) VALUES (?, 1, ?, ?)",
                (username, 1 if is_fav else 0, max_h),
            )
            channel_id = cur.lastrowid

    if is_fav:
        manager.manual_stopped.discard(channel_id)
    await manager.check_and_maybe_record(channel_id, username, max_h, start_recording=is_fav)

    with get_conn() as conn:
        row = dict(conn.execute("SELECT * FROM channels WHERE id=?", (channel_id,)).fetchone())
    return {"channel": row}


@app.patch("/api/channels/{channel_id}", dependencies=[Depends(require_auth)])
async def update_channel(channel_id: int, payload: ChannelUpdate):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM channels WHERE id=?", (channel_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Canal não encontrado.")
        favorite = (1 if payload.favorite else 0) if payload.favorite is not None else row["favorite"]
        max_height = max(0, int(payload.max_height)) if payload.max_height is not None else row["max_height"]
        conn.execute(
            "UPDATE channels SET favorite=?, max_height=? WHERE id=?",
            (favorite, max_height, channel_id),
        )
        updated = dict(conn.execute("SELECT * FROM channels WHERE id=?", (channel_id,)).fetchone())

    if favorite and channel_id not in manager.active_jobs:
        manager.manual_stopped.discard(channel_id)
        await manager.check_and_maybe_record(channel_id, updated["username"], updated["max_height"], start_recording=True)

    return {"channel": updated}


@app.post("/api/channels/{channel_id}/record", dependencies=[Depends(require_auth)])
async def record_channel(channel_id: int):
    if is_recordings_paused():
        raise HTTPException(
            status_code=409,
            detail="Gravações pausadas. Desative o botão de pausa no topo para gravar.",
        )
    low_disk, disk, min_gb = is_low_disk()
    if low_disk:
        raise HTTPException(
            status_code=507,
            detail=f"Proteção de disco ativa: {disk['free_gb']:.2f} GB livre (mínimo configurado: {min_gb:.1f} GB).",
        )
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM channels WHERE id=?", (channel_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Canal não encontrado.")
    manager.manual_stopped.discard(channel_id)
    status = await manager.check_and_maybe_record(
        channel_id, row["username"], row["max_height"], start_recording=True
    )
    return {"status": status}


@app.post("/api/channels/{channel_id}/check", dependencies=[Depends(require_auth)])
async def check_channel(channel_id: int):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM channels WHERE id=?", (channel_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Canal não encontrado.")
    should_record = bool(row["favorite"]) and (channel_id not in manager.manual_stopped)
    status = await manager.check_and_maybe_record(
        channel_id, row["username"], row["max_height"], start_recording=should_record
    )
    return {"status": status}


@app.post("/api/channels/{channel_id}/stop", dependencies=[Depends(require_auth)])
async def stop_channel(channel_id: int):
    await manager.stop_channel(channel_id, manual=True)
    return {"ok": True}


@app.delete("/api/channels/{channel_id}", dependencies=[Depends(require_auth)])
async def delete_channel(channel_id: int):
    await manager.stop_channel(channel_id)
    with get_conn() as conn:
        row = conn.execute("SELECT id FROM channels WHERE id=?", (channel_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Canal não encontrado.")
        conn.execute("DELETE FROM channels WHERE id=?", (channel_id,))
    return {"ok": True}


@app.get("/api/recordings", dependencies=[Depends(require_auth)])
def list_recordings(username: Optional[str] = None):
    with get_conn() as conn:
        if username:
            rows = conn.execute(
                "SELECT * FROM recordings WHERE username=? ORDER BY id DESC", (username,)
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM recordings ORDER BY id DESC").fetchall()
    return {"recordings": [dict(r) for r in rows]}


@app.get("/api/recordings/{recording_id}/stream", dependencies=[Depends(require_auth)])
def stream_recording(recording_id: int, request: Request):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM recordings WHERE id=?", (recording_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Gravação não encontrada.")
    path = Path(row["filepath"])
    if not path.exists():
        raise HTTPException(status_code=404, detail="Arquivo não encontrado no disco.")

    file_size = path.stat().st_size
    range_header = request.headers.get("range")
    if not range_header:
        return FileResponse(path, media_type="video/mp4")

    try:
        byte_range = range_header.strip().lower().replace("bytes=", "")
        start_str, end_str = byte_range.split("-", 1)
        start = int(start_str) if start_str else 0
        end = int(end_str) if end_str else file_size - 1
    except Exception:
        start, end = 0, file_size - 1

    start = max(0, min(start, file_size - 1))
    end = max(start, min(end, file_size - 1))
    chunk_size = end - start + 1

    def iter_file():
        with open(path, "rb") as f:
            f.seek(start)
            remaining = chunk_size
            while remaining > 0:
                data = f.read(min(65536, remaining))
                if not data:
                    break
                remaining -= len(data)
                yield data

    headers = {
        "Content-Range": f"bytes {start}-{end}/{file_size}",
        "Accept-Ranges": "bytes",
        "Content-Length": str(chunk_size),
    }
    return StreamingResponse(iter_file(), status_code=206, media_type="video/mp4", headers=headers)


@app.get("/api/recordings/{recording_id}/download", dependencies=[Depends(require_auth)])
def download_recording(recording_id: int):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM recordings WHERE id=?", (recording_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Gravação não encontrada.")
    path = Path(row["filepath"])
    if not path.exists():
        raise HTTPException(status_code=404, detail="Arquivo não encontrado no disco.")
    dl_name = row["filename"]
    disp = (row["display_name"] or "").strip()
    if disp:
        safe = re.sub(r'[\\/:*?"<>|]+', "_", disp).strip(". ")
        if safe:
            dl_name = safe if safe.lower().endswith(".mp4") else f"{safe}.mp4"
    return FileResponse(path, media_type="video/mp4", filename=dl_name)


_missing_thumbs: set[int] = set()


@app.get("/api/recordings/{recording_id}/thumb", dependencies=[Depends(require_auth)])
async def recording_thumb(recording_id: int):
    if recording_id in _missing_thumbs:
        raise HTTPException(status_code=404, detail="Thumbnail indisponível.")
    thumb = THUMBS_DIR / f"{recording_id}.jpg"
    if thumb.exists() and thumb.stat().st_size > 200:
        return FileResponse(thumb, media_type="image/jpeg", headers={"Cache-Control": "public, max-age=3600"})
    with get_conn() as conn:
        row = conn.execute("SELECT filepath, duration_seconds, status FROM recordings WHERE id=?", (recording_id,)).fetchone()
    if not row or row["status"] != "ready":
        raise HTTPException(status_code=404, detail="Thumbnail indisponível.")
    src = Path(row["filepath"])
    if not src.exists():
        raise HTTPException(status_code=404, detail="Arquivo não encontrado.")
    generated = await generate_video_thumb(src, recording_id, float(row["duration_seconds"] or 0))
    if not generated:
        _missing_thumbs.add(recording_id)
        raise HTTPException(status_code=404, detail="Não foi possível gerar thumbnail.")
    return FileResponse(generated, media_type="image/jpeg", headers={"Cache-Control": "public, max-age=3600"})


@app.patch("/api/recordings/{recording_id}", dependencies=[Depends(require_auth)])
def update_recording(recording_id: int, payload: RecordingUpdate):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM recordings WHERE id=?", (recording_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Gravação não encontrada.")
        disp = payload.display_name.strip()[:120] if payload.display_name is not None else (row["display_name"] or "")
        fav = (1 if payload.favorite else 0) if payload.favorite is not None else int(row["favorite"] or 0)
        conn.execute(
            "UPDATE recordings SET display_name=?, favorite=? WHERE id=?",
            (disp, fav, recording_id),
        )
        updated = dict(conn.execute("SELECT * FROM recordings WHERE id=?", (recording_id,)).fetchone())
    return {"recording": updated}


@app.delete("/api/recordings/{recording_id}", dependencies=[Depends(require_auth)])
def delete_recording(recording_id: int):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM recordings WHERE id=?", (recording_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Gravação não encontrada.")
        if row["status"] == "recording":
            raise HTTPException(status_code=409, detail="Pare a gravação antes de excluir.")
        if row["favorite"]:
            raise HTTPException(status_code=409, detail="Vídeo protegido (★). Remova dos favoritos antes de excluir.")
        path = Path(row["filepath"])
        if path.exists():
            path.unlink()
        thumb = THUMBS_DIR / f"{recording_id}.jpg"
        if thumb.exists():
            try:
                thumb.unlink()
            except OSError:
                pass
        conn.execute("DELETE FROM recordings WHERE id=?", (recording_id,))
    return {"ok": True}


@app.post("/api/recordings/{recording_id}/trim", dependencies=[Depends(require_auth)])
async def trim_recording(recording_id: int, payload: TrimPayload):
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM recordings WHERE id=?", (recording_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Gravação não encontrada.")
    if row["status"] != "ready":
        raise HTTPException(status_code=409, detail="Aguarde o vídeo finalizar antes de cortar.")

    src = Path(row["filepath"])
    if not src.exists():
        raise HTTPException(status_code=404, detail="Arquivo original não encontrado no disco.")

    try:
        start_s = _parse_time_to_seconds(payload.start_time)
        end_s = _parse_time_to_seconds(payload.end_time)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if end_s <= start_s:
        raise HTTPException(status_code=400, detail="O tempo final deve ser maior que o tempo inicial.")
    clip_dur = end_s - start_s

    base_stem = src.stem
    tag = f"{_fmt_tag(start_s)}-{_fmt_tag(end_s)}"
    out_name = f"{base_stem}_corte_{tag}.mp4"
    out_path = src.parent / out_name
    counter = 2
    while out_path.exists():
        out_name = f"{base_stem}_corte_{tag}_{counter}.mp4"
        out_path = src.parent / out_name
        counter += 1

    cmd = [
        "ffmpeg",
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        "-ss",
        f"{start_s:.3f}",
        "-i",
        str(src),
        "-t",
        f"{clip_dur:.3f}",
        "-c",
        "copy",
        "-avoid_negative_ts",
        "make_zero",
        str(out_path),
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    _, err = await proc.communicate()
    if proc.returncode != 0 or not out_path.exists() or out_path.stat().st_size < 1024:
        if out_path.exists():
            try:
                out_path.unlink()
            except OSError:
                pass
        detail = err.decode("utf-8", errors="ignore").strip()[:220] or "Falha ao cortar vídeo."
        raise HTTPException(status_code=500, detail=detail)

    # Probe exact clip duration
    actual_dur = clip_dur
    probe = await asyncio.create_subprocess_exec(
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        str(out_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    pout, _ = await probe.communicate()
    try:
        actual_dur = float(pout.decode().strip())
    except Exception:
        pass

    size_bytes = out_path.stat().st_size
    with get_conn() as conn:
        cur = conn.execute(
            "INSERT INTO recordings (channel_id, username, filename, filepath, status, size_bytes, duration_seconds, ended_at) "
            "VALUES (?, ?, ?, ?, 'ready', ?, ?, datetime('now'))",
            (row["channel_id"], row["username"], out_name, str(out_path), size_bytes, round(actual_dur, 1)),
        )
        new_id = cur.lastrowid
        new_row = dict(conn.execute("SELECT * FROM recordings WHERE id=?", (new_id,)).fetchone())

    await generate_video_thumb(out_path, new_id, actual_dur)
    return {"ok": True, "recording": new_row, "download_url": f"/api/recordings/{new_id}/download"}


@app.post("/api/recordings/bulk-delete", dependencies=[Depends(require_auth)])
def bulk_delete_recordings(payload: BulkDeletePayload):
    deleted = 0
    skipped_protected = 0
    with get_conn() as conn:
        for rid in payload.ids:
            row = conn.execute("SELECT * FROM recordings WHERE id=?", (rid,)).fetchone()
            if not row or row["status"] == "recording":
                continue
            if row["favorite"]:
                skipped_protected += 1
                continue
            path = Path(row["filepath"])
            if path.exists():
                try:
                    path.unlink()
                except OSError:
                    pass
            thumb = THUMBS_DIR / f"{rid}.jpg"
            if thumb.exists():
                try:
                    thumb.unlink()
                except OSError:
                    pass
            conn.execute("DELETE FROM recordings WHERE id=?", (rid,))
            deleted += 1
    return {"ok": True, "deleted": deleted, "skipped_protected": skipped_protected}


@app.post("/api/settings/password", dependencies=[Depends(require_auth)])
def change_password(payload: PasswordChangePayload, response: Response):
    current = _get_active_password()
    if current and not hmac.compare_digest(payload.current_password, current):
        raise HTTPException(status_code=400, detail="Senha atual incorreta.")
    new_pwd = payload.new_password.strip()
    if len(new_pwd) < 4:
        raise HTTPException(status_code=400, detail="A nova senha deve ter pelo menos 4 caracteres.")
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('app_password', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (new_pwd,),
        )
    response.set_cookie(
        key=SESSION_COOKIE,
        value=_sign_token(new_pwd),
        httponly=True,
        samesite="lax",
        max_age=60 * 60 * 24 * 30,
    )
    return {"ok": True}


@app.get("/api/settings/cookies", dependencies=[Depends(require_auth)])
def get_cookies():
    text = COOKIES_PATH.read_text(encoding="utf-8") if COOKIES_PATH.exists() else ""
    return {"has_cookies": bool(text.strip()), "length": len(text)}


@app.post("/api/settings/cookies", dependencies=[Depends(require_auth)])
def save_cookies(payload: CookiesPayload):
    text = payload.cookies.strip()
    if not text:
        if COOKIES_PATH.exists():
            COOKIES_PATH.unlink()
        return {"ok": True, "has_cookies": False}
    COOKIES_PATH.write_text(text + "\n", encoding="utf-8")
    return {"ok": True, "has_cookies": True}


_thumb_cache: dict[str, tuple[float, bytes, str]] = {}


@app.get("/api/channels/{username}/thumb", dependencies=[Depends(require_auth)])
def channel_thumb(username: str):
    try:
        clean = normalize_username(username)
    except ValueError:
        raise HTTPException(status_code=400, detail="Usuário inválido.")

    now = time.monotonic()
    cached = _thumb_cache.get(clean)
    if cached and (now - cached[0]) < 45:
        return Response(content=cached[1], media_type=cached[2], headers={"Cache-Control": "public, max-age=45"})

    urls = [
        f"https://jpeg.live.mmcdn.com/stream?room={clean}",
        f"https://thumb.live.mmcdn.com/riw/{clean}.jpg",
    ]
    headers = {"Referer": "https://chaturbate.com/", "User-Agent": "Mozilla/5.0"}
    for url in urls:
        try:
            r = requests.get(url, headers=headers, timeout=6)
            if r.status_code == 200 and len(r.content) > 1000:
                ctype = r.headers.get("content-type", "image/jpeg")
                _thumb_cache[clean] = (now, r.content, ctype)
                return Response(content=r.content, media_type=ctype, headers={"Cache-Control": "public, max-age=45"})
        except Exception:
            continue

    raise HTTPException(status_code=404, detail="Thumbnail indisponível.")


@app.get("/api/logs", dependencies=[Depends(require_auth)])
def get_logs(level: Optional[str] = None, limit: int = 200):
    lim = max(1, min(500, limit))
    with get_conn() as conn:
        if level == "ERROR":
            rows = conn.execute(
                "SELECT * FROM logs WHERE level='ERROR' ORDER BY id DESC LIMIT ?", (lim,)
            ).fetchall()
        elif level == "WARN":
            rows = conn.execute(
                "SELECT * FROM logs WHERE level IN ('WARN', 'ERROR') ORDER BY id DESC LIMIT ?", (lim,)
            ).fetchall()
        else:
            rows = conn.execute("SELECT * FROM logs ORDER BY id DESC LIMIT ?", (lim,)).fetchall()
    return {"logs": [dict(r) for r in rows]}


@app.delete("/api/logs", dependencies=[Depends(require_auth)])
def clear_logs():
    with get_conn() as conn:
        conn.execute("DELETE FROM logs")
    return {"ok": True}


@app.get("/", response_class=HTMLResponse)
def index():
    return (STATIC_DIR / "index.html").read_text(encoding="utf-8")
