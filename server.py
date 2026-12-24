#!/usr/bin/env python3
"""Land GIS CD Deployer & Pipeline Control Server.

Zero-dependency Python 3 stdlib server meant to run on a private Tailscale /
localhost interface. Polls a Git repository for pushes to main, selectively
rebuilds & restarts backend and pipeline Podman containers, and provides a web
UI for manual deployments, service management, cache purging, and live
step-by-step pipeline progress tracking.
"""

from __future__ import annotations

import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

# ---------------------------------------------------------------------------
# Configuration (all overridable via env vars for easy reuse across projects)
# ---------------------------------------------------------------------------
PROJECT_NAME = os.environ.get("PROJECT_NAME", "Land GIS Moldova")
REPO_DIR = Path(os.environ.get("REPO_DIR", "/var/home/mcittkmims/land-gis"))
DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/home/mcittkmims/land-gis-data"))
PROD_ENV_FILE = Path(os.environ.get("PROD_ENV_FILE", str(DATA_DIR / "prod.env")))
PIPELINE_SCRIPT = Path(
    os.environ.get("PIPELINE_SCRIPT", str(DATA_DIR / "run-pipeline.sh"))
)
BRANCH = os.environ.get("GIT_BRANCH", "main")
POLL_INTERVAL_SEC = int(os.environ.get("POLL_INTERVAL_SEC", "60"))
PORT = int(os.environ.get("DEPLOYER_PORT", "9090"))
BIND_HOSTS = [
    h.strip()
    for h in os.environ.get("BIND_HOSTS", "127.0.0.1").split(",")
    if h.strip()
]

BACKEND_IMAGE = os.environ.get("BACKEND_IMAGE", "localhost/landgis-backend:latest")
PIPELINE_IMAGE = os.environ.get("PIPELINE_IMAGE", "localhost/landgis-pipeline:latest")
PIPELINE_DOCKERFILE = os.environ.get(
    "PIPELINE_DOCKERFILE", "./pipeline/Dockerfile.cuda"
)
BACKEND_SERVICE = os.environ.get("BACKEND_SERVICE", "landgis-backend.service")
DB_SERVICE = os.environ.get("DB_SERVICE", "landgis-db.service")
TUNNEL_SERVICE = os.environ.get("TUNNEL_SERVICE", "landgis-cloudflared.service")
PIPELINE_TIMER = os.environ.get("PIPELINE_TIMER", "landgis-pipeline.timer")
SYSTEMD_USER_DIR = Path.home() / ".config" / "systemd" / "user"
TIMER_UNIT_FILE = SYSTEMD_USER_DIR / "landgis-pipeline.timer"
PIPELINE_UNIT_FILE = SYSTEMD_USER_DIR / "landgis-pipeline.service"
ALL_DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
BACKEND_HEALTH_URL = os.environ.get(
    "BACKEND_HEALTH_URL", "http://127.0.0.1:8080/api/listings?size=1"
)
PIPELINE_CONTAINER_NAME = os.environ.get(
    "PIPELINE_CONTAINER_NAME", "landgis-pipeline-run"
)

ALLOWED_SERVICES = {
    "landgis-db": DB_SERVICE,
    "landgis-backend": BACKEND_SERVICE,
    "landgis-cloudflared": TUNNEL_SERVICE,
    "landgis-pipeline": "landgis-pipeline.service",
}

STATE_DIR = DATA_DIR / "deployer"
LOGS_DIR = STATE_DIR / "logs"
RUNS_FILE = STATE_DIR / "runs.json"
UI_FILE = Path(__file__).resolve().parent / "ui" / "index.html"

PIPELINE_STEPS = [
    "collect",
    "load_listings",
    "find_parcels",
    "deduplicate",
    "purge_cache",
]

_START_RE = re.compile(r"=== START step:\s*([a-zA-Z0-9_]+)\s*===")
_END_RE = re.compile(
    r"=== END step:\s*([a-zA-Z0-9_]+)\s*(?:\(([0-9.]+)s\))?\s*(?:stats=(.*))?==="
)
_SKIP_RE = re.compile(r"Skipping step:\s*([a-zA-Z0-9_]+)")
_BATCH_RE = re.compile(r"Running parcel finder batch\s+(\d+)-(\d+)\s+of\s+(\d+)")
_PROC_RE = re.compile(
    r"processed=(\d+)/(\d+)(?:\s+id=(\d+))?\s+matched=(\d+)\s+parcels_written=(\d+)\s+errors=(\d+)\s+elapsed=([0-9.]+)s"
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def load_env_file(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.is_file():
        return out
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def run_cmd(
    cmd: list[str], cwd: Path | None = None, timeout: int = 30
) -> tuple[int, str]:
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd) if cwd else None,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
        )
        return proc.returncode, proc.stdout.strip()
    except Exception as exc:
        return 1, str(exc)


class DeployerState:
    def __init__(self) -> None:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        LOGS_DIR.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.deploy_lock = threading.Lock()
        self.auto_poll_enabled = True
        self.last_poll_at: str | None = None
        self.last_poll_error: str | None = None
        self.active_deploy: dict[str, Any] | None = None
        self.active_pipelines: dict[str, dict[str, Any]] = {}
        self._stats_cache: dict[str, Any] | None = None
        self._stats_cache_at: float = 0.0
        self.runs: list[dict[str, Any]] = self._load_runs()

    def _load_runs(self) -> list[dict[str, Any]]:
        if not RUNS_FILE.is_file():
            return []
        try:
            data = json.loads(RUNS_FILE.read_text(encoding="utf-8"))
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def _save_runs(self) -> None:
        tmp = RUNS_FILE.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(self.runs[:100], indent=2, default=str), encoding="utf-8"
        )
        tmp.replace(RUNS_FILE)

    def record_run(self, run: dict[str, Any]) -> None:
        with self.lock:
            self.runs = [r for r in self.runs if r["id"] != run["id"]]
            self.runs.insert(0, run)
            self.runs = self.runs[:100]
            self._save_runs()

    def git_info(self, fetch: bool = False) -> dict[str, Any]:
        if fetch:
            rc, out = run_cmd(
                ["git", "fetch", "origin", BRANCH], cwd=REPO_DIR, timeout=30
            )
            with self.lock:
                self.last_poll_at = utc_now()
                self.last_poll_error = None if rc == 0 else out

        _, head_sha = run_cmd(["git", "rev-parse", "--short", "HEAD"], cwd=REPO_DIR)
        _, head_full = run_cmd(["git", "rev-parse", "HEAD"], cwd=REPO_DIR)
        _, head_msg = run_cmd(["git", "log", "-1", "--pretty=%s"], cwd=REPO_DIR)
        _, head_date = run_cmd(["git", "log", "-1", "--pretty=%ci"], cwd=REPO_DIR)
        _, remote_sha = run_cmd(
            ["git", "rev-parse", "--short", f"origin/{BRANCH}"], cwd=REPO_DIR
        )
        _, remote_full = run_cmd(
            ["git", "rev-parse", f"origin/{BRANCH}"], cwd=REPO_DIR
        )
        _, behind_str = run_cmd(
            ["git", "rev-list", "--count", f"HEAD..origin/{BRANCH}"], cwd=REPO_DIR
        )
        behind = int(behind_str) if behind_str.isdigit() else 0

        changed_files: list[str] = []
        if behind > 0:
            _, diff_out = run_cmd(
                ["git", "diff", "--name-only", f"HEAD..origin/{BRANCH}"], cwd=REPO_DIR
            )
            changed_files = [f for f in diff_out.splitlines() if f.strip()]

        return {
            "branch": BRANCH,
            "head_sha": head_sha,
            "head_full": head_full,
            "head_message": head_msg,
            "head_date": head_date,
            "remote_sha": remote_sha,
            "remote_full": remote_full,
            "behind": behind,
            "changed_files": changed_files,
        }

    def service_statuses(self) -> list[dict[str, Any]]:
        units = [
            ("landgis-db", DB_SERVICE, "PostGIS Database"),
            ("landgis-backend", BACKEND_SERVICE, "Spring Boot API"),
            ("landgis-cloudflared", TUNNEL_SERVICE, "Cloudflare Tunnel"),
            ("landgis-pipeline-timer", PIPELINE_TIMER, "Nightly Scrape Timer"),
        ]
        result = []
        for key, unit, label in units:
            _, active = run_cmd(
                ["systemctl", "--user", "is-active", unit], timeout=5
            )
            _, props = run_cmd(
                [
                    "systemctl",
                    "--user",
                    "show",
                    unit,
                    "--property=ActiveEnterTimestamp,SubState,LoadState,NextElapseUSecRealtime",
                ],
                timeout=5,
            )
            meta: dict[str, str] = {}
            for line in props.splitlines():
                if "=" in line:
                    k, v = line.split("=", 1)
                    meta[k] = v
            result.append(
                {
                    "key": key,
                    "unit": unit,
                    "label": label,
                    "active": active.strip(),
                    "sub_state": meta.get("SubState", ""),
                    "load_state": meta.get("LoadState", ""),
                    "since": meta.get("ActiveEnterTimestamp", ""),
                    "next_run": meta.get("NextElapseUSecRealtime", ""),
                }
            )
        return result

    def _stream_cmd(
        self,
        cmd: list[str],
        log_file: Path,
        cwd: Path | None = None,
        on_line: Any = None,
    ) -> int:
        with log_file.open("a", encoding="utf-8") as fh:
            fh.write(f"\n$ {' '.join(cmd)}\n")
            fh.flush()
            proc = subprocess.Popen(
                cmd,
                cwd=str(cwd) if cwd else None,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            assert proc.stdout is not None
            for line in proc.stdout:
                fh.write(line)
                fh.flush()
                if on_line:
                    on_line(line)
            return proc.wait()

    def trigger_deploy(self, target: str = "auto", trigger: str = "manual") -> dict[str, Any]:
        if not self.deploy_lock.acquire(blocking=False):
            return {"error": "A deployment is already running"}

        run_id = f"deploy-{int(time.time())}"
        log_file = LOGS_DIR / f"{run_id}.log"
        run_obj: dict[str, Any] = {
            "id": run_id,
            "kind": "deploy",
            "target": target,
            "trigger": trigger,
            "status": "running",
            "started_at": utc_now(),
            "finished_at": None,
            "duration_sec": 0,
            "from_sha": "",
            "to_sha": "",
            "components": [],
            "summary": "Starting...",
        }
        with self.lock:
            self.active_deploy = run_obj
        self.record_run(run_obj)

        t = threading.Thread(
            target=self._run_deploy_worker,
            args=(run_obj, log_file, target),
            daemon=True,
        )
        t.start()
        return {"started": True, "run": run_obj}

    def _run_deploy_worker(
        self, run_obj: dict[str, Any], log_file: Path, target: str
    ) -> None:
        t0 = time.monotonic()
        try:
            with log_file.open("w", encoding="utf-8") as fh:
                fh.write(
                    f"[{utc_now()}] Deploy {run_obj['id']} (target={target}, trigger={run_obj['trigger']})\n"
                )

            info_before = self.git_info(fetch=True)
            run_obj["from_sha"] = info_before["head_sha"]
            changed = info_before["changed_files"]

            if info_before["behind"] > 0:
                rc = self._stream_cmd(
                    ["git", "pull", "--ff-only", "origin", BRANCH],
                    log_file,
                    cwd=REPO_DIR,
                )
                if rc != 0:
                    raise RuntimeError(f"git pull failed with exit code {rc}")

            info_after = self.git_info(fetch=False)
            run_obj["to_sha"] = info_after["head_sha"]

            do_backend = target in ("backend", "all") or (
                target == "auto" and any(f.startswith("backend/") for f in changed)
            )
            do_pipeline = target in ("pipeline", "all") or (
                target == "auto" and any(f.startswith("pipeline/") for f in changed)
            )

            components: list[str] = []
            if do_backend:
                components.append("backend")
            if do_pipeline:
                components.append("pipeline")
            run_obj["components"] = components

            if not components:
                run_obj["summary"] = (
                    f"Pulled {run_obj['from_sha']}..{run_obj['to_sha']}; no backend/pipeline changes"
                    if run_obj["from_sha"] != run_obj["to_sha"]
                    else "Already up to date"
                )
                run_obj["status"] = "done"
                return

            if do_backend:
                run_obj["summary"] = "Building Spring Boot backend image..."
                self.record_run(run_obj)
                rc = self._stream_cmd(
                    ["podman", "build", "-t", BACKEND_IMAGE, "./backend"],
                    log_file,
                    cwd=REPO_DIR,
                )
                if rc != 0:
                    raise RuntimeError(f"Backend image build failed (rc={rc})")

                run_obj["summary"] = "Restarting backend service..."
                self.record_run(run_obj)
                rc = self._stream_cmd(
                    ["systemctl", "--user", "restart", BACKEND_SERVICE], log_file
                )
                if rc != 0:
                    raise RuntimeError(f"Backend restart failed (rc={rc})")

                if not self._wait_backend_health(log_file):
                    raise RuntimeError("Backend failed healthcheck after restart")

            if do_pipeline:
                run_obj["summary"] = "Building pipeline image..."
                self.record_run(run_obj)
                rc = self._stream_cmd(
                    [
                        "podman",
                        "build",
                        "-t",
                        PIPELINE_IMAGE,
                        "-f",
                        PIPELINE_DOCKERFILE,
                        ".",
                    ],
                    log_file,
                    cwd=REPO_DIR,
                )
                if rc != 0:
                    raise RuntimeError(f"Pipeline image build failed (rc={rc})")

            run_obj["status"] = "done"
            run_obj["summary"] = (
                f"Deployed {', '.join(components)} at {run_obj['to_sha']}"
            )
        except Exception as exc:
            run_obj["status"] = "failed"
            run_obj["summary"] = str(exc)
            with log_file.open("a", encoding="utf-8") as fh:
                fh.write(f"\n[ERROR] {exc}\n")
        finally:
            run_obj["finished_at"] = utc_now()
            run_obj["duration_sec"] = round(time.monotonic() - t0, 1)
            with self.lock:
                self.active_deploy = None
            self.record_run(run_obj)
            self.deploy_lock.release()

    def _wait_backend_health(self, log_file: Path, timeout_sec: int = 60) -> bool:
        env = load_env_file(PROD_ENV_FILE)
        token = env.get("APP_SECURITY_PROXY_TOKEN", "")
        origin = env.get("APP_CORS_ALLOWED_ORIGINS", "https://land.chillguys.studio").split(",")[0].strip()
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            try:
                req = urllib.request.Request(
                    BACKEND_HEALTH_URL,
                    headers={
                        "X-Proxy-Token": token,
                        "X-Requested-With": "land-gis-web",
                        "Origin": origin,
                    },
                )
                with urllib.request.urlopen(req, timeout=3) as resp:
                    if resp.status == 200:
                        with log_file.open("a", encoding="utf-8") as fh:
                            fh.write(f"\n[HEALTH] Backend healthy (HTTP 200)\n")
                        return True
            except Exception:
                pass
            time.sleep(2)
        return False

    @staticmethod
    def _infer_lane(args: list[str] | None = None, cname: str = "") -> str:
        args = args or []
        if "finder" in cname or ("--skip-collect" in args and "--skip-finder" not in args):
            return "finder"
        if "scrape" in cname or "--skip-finder" in args:
            return "scrape"
        return "full"

    @staticmethod
    def _lane_container(lane: str) -> str:
        if lane == "finder":
            return "landgis-pipeline-finder"
        if lane == "scrape":
            return "landgis-pipeline-scrape"
        return "landgis-pipeline-full"

    def trigger_pipeline(self, opts: dict[str, Any]) -> dict[str, Any]:
        args: list[str] = []
        if opts.get("skip_collect"):
            args.append("--skip-collect")
        if opts.get("skip_load"):
            args.append("--skip-load")
        if opts.get("skip_finder"):
            args.append("--skip-finder")
        if opts.get("skip_dedup"):
            args.append("--skip-dedup")
        if opts.get("text_only", False):
            args.append("--text-only")
        finder_limit = opts.get("finder_limit")
        if finder_limit is not None and str(finder_limit).isdigit():
            args.extend(["--finder-limit", str(int(finder_limit))])

        lane = self._infer_lane(args)
        active = self.get_active_pipelines()
        busy_lanes = {p.get("lane", "full") for p in active}

        with self.lock:
            busy_lanes |= set(self.active_pipelines.keys())
            if lane == "full" and busy_lanes:
                return {"error": "Cannot start Full update while another pipeline is running"}
            if "full" in busy_lanes:
                return {"error": "A Full update is currently running"}
            if lane in busy_lanes:
                label = "Match parcels" if lane == "finder" else "Scrape & Dedup"
                return {"error": f"{label} is already running"}

            run_id = f"pipeline-{lane}-{int(time.time())}"
            log_file = LOGS_DIR / f"{run_id}.log"
            steps = {
                s: {"status": "pending", "duration_sec": None, "stats": ""}
                for s in PIPELINE_STEPS
            }
            run_obj: dict[str, Any] = {
                "id": run_id,
                "lane": lane,
                "container": self._lane_container(lane),
                "kind": "pipeline",
                "trigger": "manual",
                "args": args,
                "status": "running",
                "started_at": utc_now(),
                "finished_at": None,
                "duration_sec": 0,
                "steps": steps,
                "progress": {
                    "done": 0,
                    "total": 0,
                    "percent": 0.0,
                    "matched": 0,
                    "parcels_written": 0,
                    "errors": 0,
                    "sec_per_item": None,
                    "eta_sec": None,
                    "current_id": None,
                    "recent": [],
                },
                "summary": "Starting pipeline...",
            }
            self.active_pipelines[lane] = run_obj

        self.record_run(run_obj)

        t = threading.Thread(
            target=self._run_pipeline_worker,
            args=(run_obj, log_file, args, lane),
            daemon=True,
        )
        t.start()
        return {"started": True, "run": run_obj}

    def _run_pipeline_worker(
        self, run_obj: dict[str, Any], log_file: Path, args: list[str], lane: str
    ) -> None:
        t0 = time.monotonic()
        batch_offset = 0
        cum_matched = 0
        cum_parcels = 0
        cum_errors = 0
        last_batch_matched = 0
        last_batch_parcels = 0
        last_batch_errors = 0

        def on_line(line: str) -> None:
            nonlocal batch_offset, cum_matched, cum_parcels, cum_errors
            nonlocal last_batch_matched, last_batch_parcels, last_batch_errors
            clean = line.strip()
            prog = run_obj["progress"]
            if clean:
                prog["recent"] = (prog["recent"] + [clean])[-5:]
            run_obj["duration_sec"] = round(time.monotonic() - t0, 1)

            m_batch = _BATCH_RE.search(line)
            if m_batch:
                if batch_offset > 0 or last_batch_matched or last_batch_parcels or last_batch_errors:
                    cum_matched += last_batch_matched
                    cum_parcels += last_batch_parcels
                    cum_errors += last_batch_errors
                last_batch_matched = 0
                last_batch_parcels = 0
                last_batch_errors = 0
                batch_offset = int(m_batch.group(1)) - 1
                prog["total"] = int(m_batch.group(3))
                run_obj["summary"] = f"Matching parcels ({batch_offset}/{prog['total']})"
                return

            m_proc = _PROC_RE.search(line)
            if m_proc:
                b_done = int(m_proc.group(1))
                b_total = int(m_proc.group(2))
                cur_id = m_proc.group(3)
                last_batch_matched = int(m_proc.group(4))
                last_batch_parcels = int(m_proc.group(5))
                last_batch_errors = int(m_proc.group(6))

                total = prog["total"] or b_total
                done = min(total, batch_offset + b_done)
                elapsed = max(0.1, time.monotonic() - t0)
                sec_per = round(elapsed / max(1, done), 2)
                eta = int(max(0, total - done) * sec_per) if total > done else 0

                prog["done"] = done
                prog["total"] = total
                prog["percent"] = round((done / total) * 100.0, 1) if total else 0.0
                prog["matched"] = cum_matched + last_batch_matched
                prog["parcels_written"] = cum_parcels + last_batch_parcels
                prog["errors"] = cum_errors + last_batch_errors
                prog["sec_per_item"] = sec_per
                prog["eta_sec"] = eta
                prog["current_id"] = int(cur_id) if cur_id else None
                run_obj["summary"] = f"Matching {done}/{total} ({prog['percent']}%)"
                return

            m_start = _START_RE.search(line)
            if m_start:
                step = m_start.group(1)
                if step in run_obj["steps"]:
                    run_obj["steps"][step]["status"] = "running"
                    run_obj["summary"] = f"Running {step}..."
                return
            m_end = _END_RE.search(line)
            if m_end:
                step = m_end.group(1)
                if step in run_obj["steps"]:
                    run_obj["steps"][step]["status"] = "done"
                    if m_end.group(2):
                        run_obj["steps"][step]["duration_sec"] = float(m_end.group(2))
                    if m_end.group(3):
                        run_obj["steps"][step]["stats"] = m_end.group(3).strip()
                return
            m_skip = _SKIP_RE.search(line)
            if m_skip:
                step = m_skip.group(1)
                if step in run_obj["steps"]:
                    run_obj["steps"][step]["status"] = "skipped"

        try:
            with log_file.open("w", encoding="utf-8") as fh:
                fh.write(f"[{utc_now()}] Pipeline run {run_obj['id']} args={args}\n")

            rc = self._stream_cmd(
                [str(PIPELINE_SCRIPT), *args], log_file, on_line=on_line
            )
            if rc != 0:
                for st in run_obj["steps"].values():
                    if st["status"] == "running":
                        st["status"] = "failed"
                raise RuntimeError(f"Pipeline exited with code {rc}")

            run_obj["status"] = "done"
            run_obj["summary"] = "Pipeline completed successfully"
        except Exception as exc:
            run_obj["status"] = "failed"
            run_obj["summary"] = str(exc)
            with log_file.open("a", encoding="utf-8") as fh:
                fh.write(f"\n[ERROR] {exc}\n")
        finally:
            run_obj["finished_at"] = utc_now()
            run_obj["duration_sec"] = round(time.monotonic() - t0, 1)
            with self.lock:
                if self.active_pipelines.get(lane, {}).get("id") == run_obj["id"]:
                    self.active_pipelines.pop(lane, None)
            self._stats_cache_at = 0.0
            self.record_run(run_obj)

    def stop_pipeline(self, target: str | None = None) -> dict[str, Any]:
        if target in ("full", "scrape", "finder"):
            candidates = [self._lane_container(target)]
        elif target and re.match(r"^landgis-pipeline-[a-zA-Z0-9_-]+$", target):
            candidates = [target]
        else:
            candidates = [
                "landgis-pipeline-full",
                "landgis-pipeline-scrape",
                "landgis-pipeline-finder",
                PIPELINE_CONTAINER_NAME,
            ]
        outputs = []
        ok = False
        for cname in candidates:
            rc, _ = run_cmd(["podman", "stop", "-t", "10", cname], timeout=20)
            if rc == 0:
                ok = True
                outputs.append(f"Stopped {cname}")
        return {"ok": ok, "output": "\n".join(outputs) or "No matching active pipeline container"}

    def purge_cache(self) -> dict[str, Any]:
        env = load_env_file(PROD_ENV_FILE)
        url = env.get("CACHE_PURGE_URL", "")
        token = env.get("CACHE_PURGE_TOKEN", "")
        if not url or not token:
            return {"ok": False, "error": "CACHE_PURGE_URL or CACHE_PURGE_TOKEN not configured"}
        try:
            req = urllib.request.Request(
                url,
                data=json.dumps({"reason": "manual_ui"}).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "X-Purge-Token": token,
                    "User-Agent": "land-gis-deployer/1.0",
                },
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                return {"ok": 200 <= resp.status < 300, "status": resp.status, "body": body}
        except urllib.error.HTTPError as exc:
            return {
                "ok": False,
                "status": exc.code,
                "body": exc.read().decode("utf-8", errors="replace"),
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc)}

    def get_schedule(self) -> dict[str, Any]:
        _, enabled_out = run_cmd(
            ["systemctl", "--user", "is-enabled", PIPELINE_TIMER], timeout=5
        )
        enabled = enabled_out.strip() == "enabled"
        _, next_out = run_cmd(
            [
                "systemctl",
                "--user",
                "show",
                PIPELINE_TIMER,
                "--property=NextElapseUSecRealtime",
            ],
            timeout=5,
        )
        next_run = ""
        if "=" in next_out:
            next_run = next_out.split("=", 1)[1].strip()

        days = list(ALL_DAYS)
        run_time = "03:00"
        if TIMER_UNIT_FILE.is_file():
            txt = TIMER_UNIT_FILE.read_text(encoding="utf-8", errors="replace")
            m = re.search(r"^OnCalendar=(.+)$", txt, re.MULTILINE)
            if m:
                expr = m.group(1).strip()
                tm = re.search(r"(\d{2}:\d{2})", expr)
                if tm:
                    run_time = tm.group(1)
                day_part = expr.split()[0] if " " in expr else ""
                parsed_days = [d for d in day_part.split(",") if d in ALL_DAYS]
                if parsed_days:
                    days = parsed_days

        mode = "full"
        if PIPELINE_UNIT_FILE.is_file():
            stxt = PIPELINE_UNIT_FILE.read_text(encoding="utf-8", errors="replace")
            if "--skip-finder" in stxt:
                mode = "scrape"
            elif "--skip-collect" in stxt:
                mode = "finder"

        return {
            "enabled": enabled,
            "time": run_time,
            "days": days,
            "mode": mode,
            "next_run": next_run,
        }

    def save_schedule(self, body: dict[str, Any]) -> dict[str, Any]:
        enabled = bool(body.get("enabled", True))
        run_time = str(body.get("time", "03:00")).strip()
        if not re.match(r"^([01]\d|2[0-3]):[0-5]\d$", run_time):
            return {"error": "Invalid time format (use HH:MM)"}

        raw_days = body.get("days", ALL_DAYS)
        days = [d for d in ALL_DAYS if isinstance(raw_days, list) and d in raw_days]
        mode = str(body.get("mode", "full"))
        if mode not in ("full", "scrape", "finder"):
            mode = "full"

        if not days:
            enabled = False

        day_prefix = "" if len(days) == 7 or not days else ",".join(days) + " "
        on_cal = f"{day_prefix}*-*-* {run_time}:00"

        exec_args = (
            "--skip-finder"
            if mode == "scrape"
            else "--skip-collect --skip-load --skip-dedup"
            if mode == "finder"
            else ""
        )

        SYSTEMD_USER_DIR.mkdir(parents=True, exist_ok=True)
        PIPELINE_UNIT_FILE.write_text(
            f"""[Unit]
Description=Land GIS Scheduled Pipeline
After=landgis-db.service

[Service]
Type=oneshot
ExecStart={PIPELINE_SCRIPT} {exec_args}
StandardOutput=journal
StandardError=journal
""",
            encoding="utf-8",
        )
        TIMER_UNIT_FILE.write_text(
            f"""[Unit]
Description=Run Land GIS Scheduled Pipeline

[Timer]
OnCalendar={on_cal}
RandomizedDelaySec=5m
Persistent=true

[Install]
WantedBy=timers.target
""",
            encoding="utf-8",
        )
        run_cmd(["systemctl", "--user", "daemon-reload"], timeout=10)
        if enabled:
            run_cmd(["systemctl", "--user", "enable", "--now", PIPELINE_TIMER], timeout=10)
        else:
            run_cmd(["systemctl", "--user", "disable", "--now", PIPELINE_TIMER], timeout=10)

        return {"ok": True, "schedule": self.get_schedule()}

    def _parse_external_container(self, cname: str) -> dict[str, Any]:
        _, logs = run_cmd(["podman", "logs", cname], timeout=12)
        _, started_raw = run_cmd(
            ["podman", "inspect", "-f", "{{.State.StartedAt}}", cname], timeout=5
        )
        total_elapsed = 0.0
        if started_raw:
            try:
                # e.g. 2026-12-21 22:45:29.699874017 +0200 EET or ISO8601
                m_ts = re.match(
                    r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.\d+)?\s*(Z|[+-]\d{2}:?\d{2})?",
                    started_raw.strip(),
                )
                if m_ts:
                    tz = m_ts.group(3) or "Z"
                    if tz == "Z":
                        tz = "+00:00"
                    elif len(tz) == 5:
                        tz = tz[:3] + ":" + tz[3:]
                    dt = datetime.fromisoformat(f"{m_ts.group(1)}T{m_ts.group(2)}{tz}")
                    total_elapsed = max(0.0, (datetime.now(timezone.utc) - dt.astimezone(timezone.utc)).total_seconds())
            except Exception:
                pass

        lane = self._infer_lane(cname=cname)
        steps = {
            s: {"status": "pending", "duration_sec": None, "stats": ""}
            for s in PIPELINE_STEPS
        }
        prog: dict[str, Any] = {
            "done": 0,
            "total": 0,
            "percent": 0.0,
            "matched": 0,
            "parcels_written": 0,
            "errors": 0,
            "sec_per_item": None,
            "eta_sec": None,
            "current_id": None,
            "recent": [],
        }
        batch_offset = 0
        cum_matched = cum_parcels = cum_errors = 0
        last_bm = last_bp = last_be = 0
        batch_elapsed = 0.0
        summary = f"Running ({cname})"

        for line in logs.splitlines():
            clean = line.strip()
            if clean:
                prog["recent"] = (prog["recent"] + [clean])[-6:]
            m_b = _BATCH_RE.search(line)
            if m_b:
                if batch_offset > 0 or last_bm or last_bp or last_be:
                    cum_matched += last_bm
                    cum_parcels += last_bp
                    cum_errors += last_be
                last_bm = last_bp = last_be = 0
                batch_offset = int(m_b.group(1)) - 1
                prog["total"] = int(m_b.group(3))
                steps["find_parcels"]["status"] = "running"
                continue
            m_p = _PROC_RE.search(line)
            if m_p:
                b_done = int(m_p.group(1))
                b_total = int(m_p.group(2))
                cur_id = m_p.group(3)
                last_bm = int(m_p.group(4))
                last_bp = int(m_p.group(5))
                last_be = int(m_p.group(6))
                batch_elapsed = float(m_p.group(7))
                total = prog["total"] or b_total
                done = min(total, batch_offset + b_done)
                elapsed_for_rate = total_elapsed if total_elapsed > 60 and done > 0 else batch_elapsed
                denom = done if (total_elapsed > 60 and done > 0) else max(1, b_done)
                sec_per = round(elapsed_for_rate / max(1, denom), 2)
                eta = int(max(0, total - done) * sec_per) if total > done else 0
                prog["done"] = done
                prog["total"] = total
                prog["percent"] = round((done / total) * 100.0, 1) if total else 0.0
                prog["matched"] = cum_matched + last_bm
                prog["parcels_written"] = cum_parcels + last_bp
                prog["errors"] = cum_errors + last_be
                prog["sec_per_item"] = sec_per
                prog["eta_sec"] = eta
                prog["current_id"] = int(cur_id) if cur_id else None
                steps["find_parcels"]["status"] = "running"
                summary = f"Matching {done}/{total} ({prog['percent']}%)"
                continue
            m_s = _START_RE.search(line)
            if m_s and m_s.group(1) in steps:
                steps[m_s.group(1)]["status"] = "running"
                summary = f"Running {m_s.group(1)}..."
                continue
            m_e = _END_RE.search(line)
            if m_e and m_e.group(1) in steps:
                steps[m_e.group(1)]["status"] = "done"
                if m_e.group(2):
                    steps[m_e.group(1)]["duration_sec"] = float(m_e.group(2))
                if m_e.group(3):
                    steps[m_e.group(1)]["stats"] = m_e.group(3).strip()
                continue
            m_k = _SKIP_RE.search(line)
            if m_k and m_k.group(1) in steps:
                steps[m_k.group(1)]["status"] = "skipped"

        return {
            "id": cname,
            "lane": lane,
            "container": cname,
            "kind": "pipeline",
            "trigger": "active",
            "status": "running",
            "duration_sec": round(total_elapsed or batch_elapsed, 1),
            "steps": steps,
            "progress": prog,
            "summary": summary,
        }

    def get_active_pipelines(self) -> list[dict[str, Any]]:
        """Return all currently running pipelines (both UI-launched and external Podman containers)."""
        with self.lock:
            tracked = {lane: dict(obj) for lane, obj in self.active_pipelines.items()}

        rc, out = run_cmd(
            [
                "podman",
                "ps",
                "--filter",
                "name=landgis-pipeline-",
                "--format",
                "{{.Names}}|{{.RunningFor}}",
            ],
            timeout=5,
        )
        if rc == 0 and out.strip():
            for row in out.strip().splitlines():
                cname = row.split("|", 1)[0].strip()
                if not cname:
                    continue
                lane = self._infer_lane(cname=cname)
                if lane not in tracked:
                    tracked[lane] = self._parse_external_container(cname)

        order = {"full": 0, "scrape": 1, "finder": 2}
        return sorted(tracked.values(), key=lambda x: order.get(x.get("lane", "full"), 9))

    def get_ad_stats(self, force: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        if not force and self._stats_cache is not None and (now - self._stats_cache_at) < 15.0:
            return self._stats_cache

        sql = """
SELECT json_build_object(
  'totals', (
    SELECT json_build_object(
      'active', COUNT(*) FILTER (WHERE active),
      'inactive', COUNT(*) FILTER (WHERE NOT active),
      'total', COUNT(*),
      'matched_active', COUNT(*) FILTER (WHERE active AND EXISTS (SELECT 1 FROM listing_parcel lp WHERE lp.listing_id = listing.id)),
      'pending_matcher', COUNT(*) FILTER (WHERE active AND (finder_version IS NULL OR finder_version <> 'v9') AND NOT EXISTS (SELECT 1 FROM listing_parcel lp WHERE lp.listing_id = listing.id)),
      'checked_unmatched', COUNT(*) FILTER (WHERE active AND finder_version = 'v9' AND NOT EXISTS (SELECT 1 FROM listing_parcel lp WHERE lp.listing_id = listing.id)),
      'added_24h', COUNT(*) FILTER (WHERE active AND first_seen_at >= now() - interval '24 hours'),
      'parcels', (SELECT COUNT(*) FROM parcel),
      'dup_groups', (SELECT COUNT(*) FROM duplicate_group),
      'dup_members', (SELECT COUNT(*) FROM duplicate_group_member m JOIN listing l ON l.id = m.listing_id WHERE l.active)
    ) FROM listing
  ),
  'by_portal', COALESCE((
    SELECT json_agg(row_to_json(p) ORDER BY p.active DESC)
    FROM (
      SELECT
        portal,
        COUNT(*) FILTER (WHERE active) AS active,
        COUNT(*) FILTER (WHERE NOT active) AS inactive,
        COUNT(*) FILTER (WHERE active AND EXISTS (SELECT 1 FROM listing_parcel lp WHERE lp.listing_id = listing.id)) AS matched,
        COUNT(*) FILTER (WHERE active AND (finder_version IS NULL OR finder_version <> 'v9') AND NOT EXISTS (SELECT 1 FROM listing_parcel lp WHERE lp.listing_id = listing.id)) AS pending_matcher,
        COUNT(*) FILTER (WHERE active AND first_seen_at >= now() - interval '24 hours') AS added_24h
      FROM listing
      GROUP BY portal
    ) p
  ), '[]'::json),
  'by_kind', COALESCE((
    SELECT json_agg(row_to_json(k) ORDER BY k.count DESC)
    FROM (
      SELECT location_kind AS kind, COUNT(*) AS count
      FROM listing
      WHERE active
      GROUP BY location_kind
    ) k
  ), '[]'::json),
  'by_method', COALESCE((
    SELECT json_agg(row_to_json(m) ORDER BY m.count DESC)
    FROM (
      SELECT lp.method, COUNT(DISTINCT lp.listing_id) AS count
      FROM listing_parcel lp
      JOIN listing l ON l.id = lp.listing_id
      WHERE l.active
      GROUP BY lp.method
    ) m
  ), '[]'::json)
);
"""
        rc, out = run_cmd(
            ["podman", "exec", "landgis-db", "psql", "-U", "landgis", "-d", "landgis", "-At", "-c", sql],
            timeout=10,
        )
        if rc != 0 or not out.strip():
            return {"error": out or "Could not query database", "updated_at": utc_now()}
        try:
            data = json.loads(out.strip())
            data["updated_at"] = utc_now()
            self._stats_cache = data
            self._stats_cache_at = now
            return data
        except Exception as exc:
            return {"error": str(exc), "updated_at": utc_now()}

    def poll_loop(self) -> None:
        while True:
            time.sleep(POLL_INTERVAL_SEC)
            if not self.auto_poll_enabled:
                continue
            try:
                info = self.git_info(fetch=True)
                if info["behind"] > 0 and self.active_deploy is None:
                    self.trigger_deploy(target="auto", trigger="git-poll")
            except Exception as exc:
                with self.lock:
                    self.last_poll_error = str(exc)


STATE = DeployerState()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        sys.stderr.write(f"[http] {self.address_string()} - {fmt % args}\n")

    def _send_json(self, data: Any, status: int = 200) -> None:
        body = json.dumps(data, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(min(length, 65536))
        try:
            data = json.loads(raw.decode("utf-8"))
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)

        if path == "/" or path == "/index.html":
            html = UI_FILE.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(html)
            return

        if path == "/api/status":
            fetch = qs.get("fetch", ["0"])[0] == "1"
            active_pipes = STATE.get_active_pipelines()
            self._send_json(
                {
                    "project": PROJECT_NAME,
                    "host": socket.gethostname(),
                    "auto_poll_enabled": STATE.auto_poll_enabled,
                    "poll_interval_sec": POLL_INTERVAL_SEC,
                    "last_poll_at": STATE.last_poll_at,
                    "last_poll_error": STATE.last_poll_error,
                    "git": STATE.git_info(fetch=fetch),
                    "services": STATE.service_statuses(),
                    "schedule": STATE.get_schedule(),
                    "active_deploy": STATE.active_deploy,
                    "active_pipeline": active_pipes[0] if active_pipes else None,
                    "active_pipelines": active_pipes,
                    "runs": STATE.runs[:30],
                }
            )
            return

        if path == "/api/stats":
            force = qs.get("refresh", ["0"])[0] == "1"
            self._send_json(STATE.get_ad_stats(force=force))
            return

        if path.startswith("/api/runs/") and path.endswith("/log"):
            run_id = path[len("/api/runs/") : -len("/log")]
            if not re.match(r"^[a-zA-Z0-9_-]+$", run_id):
                self._send_json({"error": "invalid run id"}, 400)
                return
            tail = int(qs.get("tail", ["300"])[0])
            log_path = LOGS_DIR / f"{run_id}.log"
            if log_path.is_file():
                lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
                self._send_json({"id": run_id, "log": "\n".join(lines[-tail:])})
                return
            if run_id.startswith("landgis-pipeline-"):
                _, out = run_cmd(["podman", "logs", "--tail", str(tail), run_id], timeout=10)
                self._send_json({"id": run_id, "log": out or "(no log yet)"})
                return
            self._send_json({"id": run_id, "log": "(no log yet)"})
            return

        if path.startswith("/api/journal/"):
            key = path[len("/api/journal/") :]
            unit = ALLOWED_SERVICES.get(key)
            if not unit:
                self._send_json({"error": "unknown service"}, 404)
                return
            lines_n = min(int(qs.get("lines", ["120"])[0]), 500)
            _, out = run_cmd(
                ["journalctl", "--user", "-u", unit, "-n", str(lines_n), "--no-pager"],
                timeout=10,
            )
            self._send_json({"service": key, "unit": unit, "log": out})
            return

        self._send_json({"error": "not found"}, 404)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        body = self._read_json()

        if path == "/api/deploy":
            target = str(body.get("target", "auto"))
            if target not in ("auto", "backend", "pipeline", "all"):
                self._send_json({"error": "invalid target"}, 400)
                return
            res = STATE.trigger_deploy(target=target, trigger="manual")
            self._send_json(res, 200 if "error" not in res else 409)
            return

        if path == "/api/pipeline/start":
            res = STATE.trigger_pipeline(body)
            self._send_json(res, 200 if "error" not in res else 409)
            return

        if path == "/api/pipeline/stop":
            target = body.get("lane") or body.get("container") or body.get("id")
            self._send_json(STATE.stop_pipeline(str(target) if target else None))
            return

        if path == "/api/cache/purge":
            self._send_json(STATE.purge_cache())
            return

        if path == "/api/autopoll":
            STATE.auto_poll_enabled = bool(body.get("enabled", True))
            self._send_json({"auto_poll_enabled": STATE.auto_poll_enabled})
            return

        if path == "/api/schedule":
            res = STATE.save_schedule(body)
            self._send_json(res, 200 if "error" not in res else 400)
            return

        if path.startswith("/api/service/") and path.endswith("/restart"):
            key = path[len("/api/service/") : -len("/restart")]
            unit = ALLOWED_SERVICES.get(key)
            if not unit:
                self._send_json({"error": "unknown service"}, 404)
                return
            rc, out = run_cmd(["systemctl", "--user", "restart", unit], timeout=30)
            self._send_json({"ok": rc == 0, "unit": unit, "output": out})
            return

        self._send_json({"error": "not found"}, 404)


def main() -> None:
    poller = threading.Thread(target=STATE.poll_loop, daemon=True)
    poller.start()

    servers: list[ThreadingHTTPServer] = []
    threads: list[threading.Thread] = []
    for host in BIND_HOSTS:
        srv = ThreadingHTTPServer((host, PORT), Handler)
        servers.append(srv)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        threads.append(t)
        print(f"Deployer listening on http://{host}:{PORT}", flush=True)

    stop_event = threading.Event()

    def handle_sig(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    while not stop_event.is_set():
        stop_event.wait(1)

    for srv in servers:
        srv.shutdown()


if __name__ == "__main__":
    main()
