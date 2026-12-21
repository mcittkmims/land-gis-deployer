# Land GIS Deployer

Lightweight, zero-dependency Python CD & pipeline control panel for `land-gis` on `bazzite`.

## Features
- **Automatic Git CD:** Polls `origin/main` every 60s and selectively rebuilds & restarts `backend/` (Spring Boot) and/or `pipeline/` (Python scraper/matcher) when those paths change.
- **Manual Deployments:** One-click rebuild for backend, pipeline, or both, plus Cloudflare cache purge.
- **Pipeline Control & Live Progress:** Trigger or cancel scraping/loading/parcel-matching/deduplication runs with step-by-step live status, elapsed time, and streaming logs.
- **Private by Design:** Binds strictly to Tailscale IP and `127.0.0.1` (never exposed publicly or through Cloudflare Tunnel).

## Configuration (Environment Variables)
All paths, container/service names, and ports are configurable via environment variables so this deployer can be reused for other `*.chillguys.studio` projects:
- `PROJECT_NAME`, `REPO_DIR`, `DATA_DIR`, `PROD_ENV_FILE`, `PIPELINE_SCRIPT`, `GIT_BRANCH`
- `BIND_HOSTS` (comma-separated, e.g. `127.0.0.1,100.102.29.34`), `DEPLOYER_PORT` (default `9090`)
- `POLL_INTERVAL_SEC` (default `60`)
