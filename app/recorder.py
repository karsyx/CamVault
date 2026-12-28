import asyncio
import json
import os
import re
import shutil
import signal
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urljoin

from curl_cffi.requests import AsyncSession as CffiAsyncSession

from app.db import DATA_DIR, add_log, get_conn

DOWNLOADS_DIR = Path(os.environ.get("DOWNLOADS_DIR", "/downloads"))
THUMBS_DIR = DATA_DIR / "thumbs"
COOKIES_PATH = DATA_DIR / "cookies.txt"
POLL_INTERVAL_SECONDS = int(os.environ.get("POLL_INTERVAL_SECONDS", "120"))
POLL_CHANNEL_DELAY_SECONDS = float(os.environ.get("POLL_CHANNEL_DELAY_SECONDS", "2.0"))
MAX_CONCURRENT_RECORDINGS = int(os.environ.get("MAX_CONCURRENT_RECORDINGS", "0"))
MIN_FREE_DISK_PERCENT = float(os.environ.get("MIN_FREE_DISK_PERCENT", "5.0"))
DEFAULT_MIN_FREE_GB = float(os.environ.get("MIN_FREE_DISK_GB", "10.0"))
STALL_TIMEOUT_SECONDS = int(os.environ.get("STALL_TIMEOUT_SECONDS", "90"))

DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def normalize_username(raw: str) -> str:
    text = raw.strip()
    m = re.search(r"chaturbate\.com/([^/?#]+)", text, re.IGNORECASE)
    if m:
        text = m.group(1)
    text = text.strip("/").lower()
    if not re.match(r"^[a-z0-9_.-]+$", text):
        raise ValueError("Invalid username.")
    return text


def free_disk_info() -> dict:
    DOWNLOADS_DIR.mkdir(parents=True, exist_ok=True)
    usage = shutil.disk_usage(DOWNLOADS_DIR)
    free_pct = (usage.free / usage.total) * 100 if usage.total else 0.0
    free_gb = usage.free / (1024 ** 3)
    return {
        "total_bytes": usage.total,
        "used_bytes": usage.used,
        "free_bytes": usage.free,
        "free_gb": round(free_gb, 2),
        "free_percent": round(free_pct, 1),
    }


def get_min_free_gb() -> float:
    try:
        with get_conn() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key='min_free_gb'").fetchone()
            if row and row["value"] is not None:
                return max(0.0, float(row["value"]))
    except Exception:
        pass
    return DEFAULT_MIN_FREE_GB


def is_low_disk() -> tuple[bool, dict, float]:
    disk = free_disk_info()
    min_gb = get_min_free_gb()
    low = (min_gb > 0 and disk["free_gb"] < min_gb) or (min_gb <= 0 and disk["free_percent"] < MIN_FREE_DISK_PERCENT)
    return low, disk, min_gb


def is_recordings_paused() -> bool:
    try:
        with get_conn() as conn:
            row = conn.execute("SELECT value FROM settings WHERE key='recordings_paused'").fetchone()
            return bool(row and str(row["value"]) == "1")
    except Exception:
        return False


def _dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for p in path.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total


def _video_size_bytes(path: Path) -> int:
    """Estimate bytes belonging to video track(s), ignoring audio-only files."""
    total = 0
    if not path.exists():
        return 0
    for p in path.rglob("*"):
        if not p.is_file():
            continue
        suf = p.suffix.lower()
        name = p.name.lower()
        if suf not in (".ts", ".mp4", ".mkv", ".m4s"):
            continue
        if "audio" in name or "_aud" in name or suf in (".m4a", ".aac", ".opus"):
            continue
        try:
            total += p.stat().st_size
        except OSError:
            pass
    return total


async def _has_stream_type(path: Path, stream_type: str) -> bool:
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error",
            "-select_streams", f"{stream_type[0]}:0",
            "-show_entries", "stream=codec_type",
            "-of", "csv=p=0",
            str(path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        out, _ = await asyncio.wait_for(proc.communicate(), timeout=10)
        return stream_type in out.decode("utf-8", errors="ignore").lower()
    except Exception:
        return False


async def generate_video_thumb(video_path: Path, recording_id: int, duration: float = 0.0) -> Optional[Path]:
    THUMBS_DIR.mkdir(parents=True, exist_ok=True)
    out = THUMBS_DIR / f"{recording_id}.jpg"
    seek_s = min(5.0, max(0.0, duration / 3.0)) if duration > 0 else 2.0
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-ss", f"{seek_s:.2f}", "-i", str(video_path),
        "-vframes", "1", "-vf", "scale=320:-2", "-q:v", "5", str(out),
    ]
    try:
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        await asyncio.wait_for(proc.wait(), timeout=15)
        if out.exists() and out.stat().st_size > 200:
            return out
    except Exception:
        pass
    return None


@dataclass
class ActiveJob:
    channel_id: int
    username: str
    recording_id: int
    tmp_dir: Path
    final_mp4: Path
    process: Optional[asyncio.subprocess.Process] = None
    stop_requested: bool = False
    started_monotonic: float = field(default_factory=time.monotonic)


class RecorderManager:
    def __init__(self) -> None:
        self.active_jobs: dict[int, ActiveJob] = {}
        self.manual_stopped: set[int] = set()
        self._monitor_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()
        self._probe_sem = asyncio.Semaphore(2)

    def start(self) -> None:
        DOWNLOADS_DIR.mkdir(parents=True, exist_ok=True)
        # Mark any stale 'recording' / 'processing' rows from a previous crash as error
        with get_conn() as conn:
            conn.execute(
                "UPDATE recordings SET status='error', ended_at=datetime('now') "
                "WHERE status IN ('recording', 'processing')"
            )
            conn.execute("UPDATE channels SET status='offline' WHERE status='recording'")
        self._monitor_task = asyncio.create_task(self._monitor_loop())

    async def shutdown(self) -> None:
        self._stop_event.set()
        for channel_id in list(self.active_jobs.keys()):
            await self.stop_channel(channel_id)
        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass

    async def _monitor_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self._poll_once()
            except Exception:
                pass
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=POLL_INTERVAL_SECONDS)
            except asyncio.TimeoutError:
                continue

    async def _poll_once(self) -> None:
        paused = is_recordings_paused()
        low_disk, disk, min_gb = is_low_disk()
        if low_disk and self.active_jobs:
            add_log(
                "WARN",
                f"Disk protection triggered ({disk['free_gb']:.2f} GB free < {min_gb:.1f} GB limit). Stopping {len(self.active_jobs)} recording(s).",
            )
            for cid in list(self.active_jobs.keys()):
                await self.stop_channel(cid, manual=False)

        with get_conn() as conn:
            rows = conn.execute(
                "SELECT id, username, favorite, max_height FROM channels ORDER BY favorite DESC, id ASC"
            ).fetchall()

        consecutive_403 = 0
        for idx, row in enumerate(rows):
            if self._stop_event.is_set():
                break
            cid = row["id"]
            if cid in self.active_jobs:
                continue
            is_fav = bool(row["favorite"])
            should_auto_record = is_fav and (cid not in self.manual_stopped) and not low_disk and not paused
            if should_auto_record and MAX_CONCURRENT_RECORDINGS > 0 and len(self.active_jobs) >= MAX_CONCURRENT_RECORDINGS:
                should_auto_record = False
            try:
                async with self._probe_sem:
                    status = await self.check_and_maybe_record(
                        cid, row["username"], row["max_height"], start_recording=should_auto_record
                    )
            except Exception:
                status = "offline"

            if status in ("offline", "private"):
                self.manual_stopped.discard(cid)
            if is_fav and low_disk and status == "online":
                with get_conn() as conn:
                    conn.execute(
                        "UPDATE channels SET last_error=? WHERE id=?",
                        ("Insufficient disk space.", cid),
                    )

            # Backoff early if Cloudflare returns consecutive 403s
            with get_conn() as conn:
                err_row = conn.execute("SELECT last_error FROM channels WHERE id=?", (cid,)).fetchone()
                last_err = (err_row["last_error"] if err_row else "") or ""
            if "HTTP 403" in last_err:
                consecutive_403 += 1
                if consecutive_403 >= 3:
                    add_log("WARN", "Consecutive HTTP 403 responses detected — pausing remaining checks until next cycle.")
                    break
            else:
                consecutive_403 = 0

            if idx < len(rows) - 1 and POLL_CHANNEL_DELAY_SECONDS > 0:
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=POLL_CHANNEL_DELAY_SECONDS)
                    break
                except asyncio.TimeoutError:
                    pass

    async def probe_chaturbate(
        self, username: str, max_height: int = 0, resolve_streams: bool = False
    ) -> dict:
        headers_api = {
            "X-Requested-With": "XMLHttpRequest",
            "Referer": f"https://chaturbate.com/{username}/",
            "Origin": "https://chaturbate.com",
        }
        headers_cdn = {
            "Referer": "https://chaturbate.com/",
            "Origin": "https://chaturbate.com",
        }
        try:
            async with CffiAsyncSession(impersonate="chrome", timeout=20) as session:
                r = await session.post(
                    "https://chaturbate.com/get_edge_hls_url_ajax/",
                    data={"room_slug": username, "bandwidth": "high"},
                    headers=headers_api,
                )
                if r.status_code != 200:
                    msg = f"HTTP {r.status_code} while checking room."
                    add_log("ERROR", msg, username)
                    return {"status": "offline", "error": msg}
                data = r.json()
                room_status = str(data.get("room_status") or "").lower()
                master_url = str(data.get("url") or "").strip()
                if not data.get("success") or not master_url:
                    if any(k in room_status for k in ("private", "password", "hidden", "away", "group", "ticket")):
                        return {"status": "private", "error": f"Room is {room_status}."}
                    return {"status": "offline", "error": ""}

                if not resolve_streams:
                    return {"status": "online", "error": ""}

                # Fetch master LL-HLS playlist with Origin + Referer to extract session chunklists
                rm = await session.get(master_url, headers=headers_cdn)
                if rm.status_code != 200 or "#EXTM3U" not in rm.text:
                    msg = f"Failed to read m3u8 playlist (HTTP {rm.status_code})."
                    add_log("ERROR", msg, username)
                    return {"status": "error", "error": msg}

                video_variants: list[tuple[int, int, str]] = []
                audio_variants: list[tuple[int, str]] = []
                lines = rm.text.splitlines()
                for i, raw in enumerate(lines):
                    line = raw.strip()
                    if line.startswith("#EXT-X-MEDIA:") and "TYPE=AUDIO" in line:
                        m_uri = re.search(r'URI="([^"]+)"', line)
                        if m_uri:
                            score = 2 if "128" in line or "DEFAULT=YES" in line else 1
                            audio_variants.append((score, urljoin(master_url, m_uri.group(1))))
                    elif line.startswith("#EXT-X-STREAM-INF:") and i + 1 < len(lines):
                        nxt = lines[i + 1].strip()
                        if nxt and not nxt.startswith("#"):
                            m_res = re.search(r"RESOLUTION=\d+x(\d+)", line)
                            m_bw = re.search(r"BANDWIDTH=(\d+)", line)
                            h = int(m_res.group(1)) if m_res else 0
                            bw = int(m_bw.group(1)) if m_bw else 0
                            video_variants.append((h, bw, urljoin(master_url, nxt)))

                if not video_variants:
                    return {
                        "status": "online",
                        "video_url": master_url,
                        "audio_url": None,
                        "user_agent": DEFAULT_UA,
                        "error": "",
                    }

                candidates = video_variants
                if max_height and max_height > 0:
                    filtered = [v for v in video_variants if v[0] <= max_height]
                    if filtered:
                        candidates = filtered
                best_video = max(candidates, key=lambda v: (v[0], v[1]))
                best_audio = max(audio_variants, key=lambda a: a[0])[1] if audio_variants else None
                return {
                    "status": "online",
                    "video_url": best_video[2],
                    "audio_url": best_audio,
                    "user_agent": DEFAULT_UA,
                    "error": "",
                }
        except Exception as exc:
            msg = f"Error checking Chaturbate: {str(exc)[:180]}"
            add_log("ERROR", msg, username)
            return {"status": "offline", "error": msg}

    async def check_and_maybe_record(
        self, channel_id: int, username: str, max_height: int, start_recording: bool = True
    ) -> str:
        if channel_id in self.active_jobs:
            return "recording"

        probe = await self.probe_chaturbate(username, max_height, resolve_streams=start_recording)
        if channel_id in self.active_jobs:
            return "recording"

        status = probe["status"]
        error = probe.get("error", "")

        with get_conn() as conn:
            conn.execute(
                "UPDATE channels SET status=?, last_error=?, last_checked_at=datetime('now') WHERE id=? AND status!='recording'",
                (status, error, channel_id),
            )

        if status == "online" and start_recording and probe.get("video_url"):
            await self._start_recording(channel_id, username, probe)
            return "recording"
        return status

    async def _start_recording(
        self, channel_id: int, username: str, probe: dict
    ) -> None:
        if channel_id in self.active_jobs:
            return
        if is_recordings_paused():
            return
        low_disk, disk, min_gb = is_low_disk()
        if low_disk:
            msg = f"Insufficient disk space ({disk['free_gb']:.2f} GB free < {min_gb:.1f} GB limit)."
            add_log("WARN", msg, username)
            with get_conn() as conn:
                conn.execute("UPDATE channels SET last_error=? WHERE id=?", (msg, channel_id))
            return

        ts_label = datetime.now(timezone.utc).astimezone().strftime("%Y%m%d-%H%M%S")
        user_dir = DOWNLOADS_DIR / username
        user_dir.mkdir(parents=True, exist_ok=True)
        filename = f"{username}_{ts_label}.mp4"
        final_mp4 = user_dir / filename
        tmp_dir = DOWNLOADS_DIR / ".tmp" / f"{username}_{ts_label}"
        tmp_dir.mkdir(parents=True, exist_ok=True)

        with get_conn() as conn:
            cur = conn.execute(
                "INSERT INTO recordings (channel_id, username, filename, filepath, status) VALUES (?, ?, ?, ?, 'recording')",
                (channel_id, username, filename, str(final_mp4)),
            )
            recording_id = cur.lastrowid
            conn.execute(
                "UPDATE channels SET status='recording', last_error='' WHERE id=?",
                (channel_id,),
            )

        job = ActiveJob(
            channel_id=channel_id,
            username=username,
            recording_id=recording_id,
            tmp_dir=tmp_dir,
            final_mp4=final_mp4,
        )
        self.active_jobs[channel_id] = job
        add_log("INFO", f"Recording started ({filename})", username)
        asyncio.create_task(self._run_recording_job(job, probe))

    async def _run_recording_job(self, job: ActiveJob, probe: dict) -> None:
        def _proxy_url(u: str) -> str:
            return f"http://127.0.0.1:8000/internal/hls-proxy?url={quote(u, safe='')}"

        master_m3u8 = job.tmp_dir / "master.m3u8"
        video_proxied = _proxy_url(probe["video_url"])
        if probe.get("audio_url"):
            audio_proxied = _proxy_url(probe["audio_url"])
            master_m3u8.write_text(
                "#EXTM3U\n"
                f'#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="aud",NAME="Audio",DEFAULT=YES,AUTOSELECT=YES,URI="{audio_proxied}"\n'
                '#EXT-X-STREAM-INF:BANDWIDTH=5000000,AUDIO="aud"\n'
                f"{video_proxied}\n",
                encoding="utf-8",
            )
            input_target = str(master_m3u8)
        else:
            input_target = video_proxied

        ua = probe.get("user_agent") or DEFAULT_UA
        cmd = [
            "N_m3u8DL-RE",
            input_target,
            "--save-dir",
            str(job.tmp_dir),
            "--tmp-dir",
            str(job.tmp_dir),
            "--save-name",
            "capture",
            "--live-real-time-merge",
            "--live-keep-segments",
            "false",
            "--select-video",
            "best",
            "--select-audio",
            "best",
            "--thread-count",
            "4",
            "--download-retry-count",
            "5",
            "-H",
            "Referer: https://chaturbate.com/",
            "-H",
            f"User-Agent: {ua}",
            "--no-ansi-color",
        ]

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            job.process = proc

            # Watch file size in real time while process runs (+ stall & video-only watchdog)
            async def size_watcher() -> None:
                last_size = 0
                last_growth = time.monotonic()
                last_video_size = 0
                last_video_growth = time.monotonic()
                stall_triggered = False
                while proc.returncode is None:
                    now = time.monotonic()
                    sz = _dir_size_bytes(job.tmp_dir)
                    vsz = _video_size_bytes(job.tmp_dir)
                    if sz > last_size:
                        last_size = sz
                        last_growth = now
                    if vsz > last_video_size:
                        last_video_size = vsz
                        last_video_growth = now
                    dur = now - job.started_monotonic
                    with get_conn() as conn:
                        conn.execute(
                            "UPDATE recordings SET size_bytes=?, duration_seconds=? WHERE id=?",
                            (sz, round(dur, 1), job.recording_id),
                        )
                    video_stalled = (dur >= 60 and vsz == 0 and sz > 64 * 1024) or (
                        last_video_size > 0 and (now - last_video_growth) >= STALL_TIMEOUT_SECONDS
                    )
                    total_stalled = (now - last_growth) >= STALL_TIMEOUT_SECONDS
                    if not stall_triggered and (total_stalled or video_stalled):
                        stall_triggered = True
                        reason = (
                            "Video track stalled (audio-only detected) — stopping to reconnect."
                            if video_stalled and not total_stalled
                            else f"No new data for {STALL_TIMEOUT_SECONDS}s (session expired/stalled) — finalizing to save."
                        )
                        add_log("WARN", reason, job.username)
                        try:
                            proc.send_signal(signal.SIGINT)
                        except ProcessLookupError:
                            break
                        await asyncio.sleep(6)
                        if proc.returncode is None:
                            try:
                                proc.terminate()
                            except ProcessLookupError:
                                break
                    await asyncio.sleep(2)

            watcher = asyncio.create_task(size_watcher())
            last_chunks: list[str] = []
            try:
                if proc.stdout:
                    while True:
                        chunk = await proc.stdout.read(4096)
                        if not chunk:
                            break
                        text = chunk.decode("utf-8", errors="ignore").replace("\r", "\n").strip()
                        if text:
                            last_chunks.append(text[-400:])
                            if len(last_chunks) > 5:
                                last_chunks.pop(0)
                await proc.wait()
            finally:
                watcher.cancel()
                try:
                    await watcher
                except asyncio.CancelledError:
                    pass

            if proc.returncode not in (0, None, -2, -15) and last_chunks:
                detail = " | ".join(last_chunks[-2:])
                print(f"[CamVault] N_m3u8DL-RE ({job.username}) rc={proc.returncode}: {detail}", flush=True)
                add_log("ERROR", f"N_m3u8DL-RE exited (rc={proc.returncode}): {detail[:300]}", job.username)

            with get_conn() as conn:
                conn.execute(
                    "UPDATE recordings SET status='processing' WHERE id=?",
                    (job.recording_id,),
                )

            await self._finalize_recording(job)
        except Exception as exc:
            print(f"[CamVault] recording job error ({job.username}): {exc!r}", flush=True)
            add_log("ERROR", f"Recording error: {exc}", job.username)
            with get_conn() as conn:
                conn.execute(
                    "UPDATE recordings SET status='error', ended_at=datetime('now') WHERE id=?",
                    (job.recording_id,),
                )
                conn.execute(
                    "UPDATE channels SET status='offline', last_error=? WHERE id=?",
                    (str(exc)[:200], job.channel_id),
                )
        finally:
            shutil.rmtree(job.tmp_dir, ignore_errors=True)
            self.active_jobs.pop(job.channel_id, None)
            with get_conn() as conn:
                conn.execute(
                    "UPDATE channels SET status='offline' WHERE id=? AND status='recording'",
                    (job.channel_id,),
                )

    async def _finalize_recording(self, job: ActiveJob) -> None:
        # Look for captured media files in tmp_dir
        candidates = sorted(
            [
                p
                for p in job.tmp_dir.rglob("*")
                if p.is_file() and p.suffix.lower() in (".ts", ".mp4", ".mkv", ".m4s", ".m4a") and p.stat().st_size > 1024
            ],
            key=lambda p: p.stat().st_size,
            reverse=True,
        )

        if not candidates:
            with get_conn() as conn:
                conn.execute("DELETE FROM recordings WHERE id=?", (job.recording_id,))
            return

        # Identify true video candidate (via ffprobe) so audio-only captures never get saved as MP4
        video_candidate: Optional[Path] = None
        for p in candidates:
            if await _has_stream_type(p, "video"):
                video_candidate = p
                break

        if video_candidate is None:
            add_log("WARN", "Recording discarded: audio-only capture (no video track).", job.username)
            with get_conn() as conn:
                conn.execute("DELETE FROM recordings WHERE id=?", (job.recording_id,))
            return

        # Remux into clean MP4
        ffmpeg_cmd = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-fflags", "+genpts+discardcorrupt", "-err_detect", "ignore_err",
            "-i", str(video_candidate),
        ]
        # Check if there is a separate audio file
        audio_candidate: Optional[Path] = None
        if not await _has_stream_type(video_candidate, "audio"):
            for p in candidates:
                if p != video_candidate and await _has_stream_type(p, "audio"):
                    audio_candidate = p
                    break
        if audio_candidate:
            ffmpeg_cmd.extend(["-i", str(audio_candidate), "-map", "0:v:0", "-map", "1:a:0"])
        ffmpeg_cmd.extend(["-c", "copy", str(job.final_mp4)])

        remux = await asyncio.create_subprocess_exec(
            *ffmpeg_cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, remux_err = await remux.communicate()
        if remux.returncode != 0:
            print(f"[CamVault] ffmpeg remux failed ({job.username}): {remux_err.decode(errors='ignore')[:400]}", flush=True)
            # Fallback: copy primary video track if ffmpeg mux failed
            if not job.final_mp4.exists() or job.final_mp4.stat().st_size < 1024:
                shutil.copy2(video_candidate, job.final_mp4)

        if not job.final_mp4.exists() or job.final_mp4.stat().st_size < 1024:
            with get_conn() as conn:
                conn.execute(
                    "UPDATE recordings SET status='error', ended_at=datetime('now') WHERE id=?",
                    (job.recording_id,),
                )
            return

        # Probe duration
        duration = 0.0
        probe = await asyncio.create_subprocess_exec(
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            str(job.final_mp4),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, _ = await probe.communicate()
        try:
            duration = float(out.decode().strip())
        except Exception:
            duration = time.monotonic() - job.started_monotonic

        size_bytes = job.final_mp4.stat().st_size
        with get_conn() as conn:
            conn.execute(
                "UPDATE recordings SET status='ready', size_bytes=?, duration_seconds=?, ended_at=datetime('now') WHERE id=?",
                (size_bytes, round(duration, 1), job.recording_id),
            )
        mb = size_bytes / (1024 * 1024)
        add_log("INFO", f"Recording finished: {job.final_mp4.name} ({mb:.1f} MB, {int(duration)}s)", job.username)
        await generate_video_thumb(job.final_mp4, job.recording_id, duration)

    async def stop_channel(self, channel_id: int, manual: bool = False) -> None:
        if manual:
            self.manual_stopped.add(channel_id)
        job = self.active_jobs.get(channel_id)
        if not job or not job.process:
            return
        if manual:
            add_log("INFO", "Recording stopped manually by user", job.username)
        job.stop_requested = True
        if job.process.returncode is None:
            try:
                job.process.send_signal(signal.SIGINT)
                await asyncio.wait_for(job.process.wait(), timeout=8)
            except asyncio.TimeoutError:
                job.process.terminate()
                try:
                    await asyncio.wait_for(job.process.wait(), timeout=4)
                except asyncio.TimeoutError:
                    job.process.kill()
