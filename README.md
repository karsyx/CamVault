# CamVault

Self-hosted Chaturbate live stream recorder and web media library powered by **FastAPI**, **yt-dlp**, **N_m3u8DL-RE**, and **FFmpeg**.

## Features
- Automatic live status polling (Online / Offline / Private / Recording)
- Parallel LL-HLS capture via `N_m3u8DL-RE` + fast single-pass MP4 remux via `FFmpeg`
- 4-tab dark web UI: **Vídeos Gravados**, **Canais Monitorados**, **Gravando**, **Favoritos ★** (auto-record)
- Live room thumbnail proxy, search by name, pagination (20 per page), per-channel quality settings, bulk video delete, built-in HTML5 player with HTTP Range seeking, 1-click download, and password-only login (changeable in UI)

## Quick Start (Docker Compose)
```bash
cp .env.example .env
# Edit APP_PASSWORD in .env if desired
docker compose up -d --build
```
Access at `http://localhost:9002` (default password: `camvault123`).
