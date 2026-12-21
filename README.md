# CamVault

Self-hosted Chaturbate live stream recorder and web media library built with **FastAPI**, **curl_cffi**, **N_m3u8DL-RE**, and **FFmpeg**.

## Features

- **Automatic Monitoring & Recording:** Polls live status automatically (`Online` / `Offline` / `Private` / `Recording`) and auto-records **Favorites ★** when online.
- **Reliable LL-HLS Capture:** Uses a built-in Chrome-impersonated HLS proxy + `N_m3u8DL-RE` + single-pass `FFmpeg` MP4 remux (`-c copy`), with stall detection and audio-only capture protection.
- **Modern 4-Tab Web UI:**
  - **Recorded Videos:** Auto-generated video thumbnails, sorting (newest, oldest, largest, longest, name), search, channel filter, rename, favorite/delete protection (`★`), bulk delete, 1-click MP4 download, and lossless video trimming.
  - **Monitored Channels:** Live room thumbnail previews, pagination (20 per page), per-channel max quality settings (`Best`, `1080p`, `720p`, `480p`), manual record/check, and direct links to live rooms.
  - **Recording:** Real-time view of active captures with elapsed duration, file size, and 1-click stop.
  - **Favorites ★:** Dedicated auto-recording list with direct add form.
- **Built-in HTML5 Video Player:** HTTP Range seeking, playback speed (`0.5x`–`2x`), visual clip marking (`Mark start` / `Mark end` → `Trim clip`), and YouTube-style keyboard shortcuts (`←/→` ±5s, `J/L` ±10s, `Space` play/pause, `M` mute, `F` fullscreen, `Esc` close).
- **Safety & Maintenance Controls:**
  - **Global Pause Toggle:** Instantly stops all active recordings (including favorites) and keeps recording paused until turned off.
  - **Low Disk Space Protection:** Configurable minimum free GB threshold that stops active recordings and blocks new ones when disk space runs low.
  - **Disk Usage by Channel:** Breakdown of storage used per channel with quick filtering.
  - **Channel Backup:** Export/import all monitored channels, quality settings, and favorites as JSON.
  - **Event Logs:** Built-in log viewer (last 500 events) with severity filter.
  - **Password Protection:** Password-only login changeable directly from Settings.
  - **GitHub Auto-Updater:** Daily update check (public or private repos) with 1-click update via a safe host-side updater script.

## Quick Start (Docker Compose)

```bash
cp .env.example .env
# Edit APP_PASSWORD in .env if desired
docker compose up -d --build
```

Open `http://localhost:9002` in your browser (default password: `camvault123`).

## Optional: 1-Click GitHub Updates

To enable 1-click updates from **Settings → GitHub Updates** without exposing `docker.sock` to the container, schedule `host_updater.sh` in your host user's `crontab`:

```bash
chmod +x /path/to/CamVault/host_updater.sh
(crontab -l 2>/dev/null; echo "* * * * * /path/to/CamVault/host_updater.sh >>/tmp/camvault_updater.log 2>&1") | crontab -
```

Then configure your repository (`owner/repo`) and optional GitHub Personal Access Token (only needed for private repos) inside **⚙ Settings → GitHub Updates**.
