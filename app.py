"""
SchemSync broker: stores schematics, exposes HTTP + WebSocket for Paper plugin sync,
optional webhooks from the plugin, and scheduled backups.

Configuration: conf.txt next to this file (or path from SCHEMSYNC_CONF).
Precedence for each setting: environment variable > conf.txt > built-in default.
"""
from __future__ import annotations

import asyncio
import os
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Optional

from fastapi import Depends, FastAPI, File, Form, Header, HTTPException, UploadFile, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response


def _strip_inline_comment(value: str) -> str:
    value = value.strip()
    if "#" in value:
        value = value.split("#", 1)[0].strip()
    return value


def _load_conf_txt(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.is_file():
        return out
    text = path.read_text(encoding="utf-8")
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            continue
        key, _, rest = line.partition("=")
        key = key.strip().lower()
        val = _strip_inline_comment(rest)
        if key:
            out[key] = val
    return out


def _conf_path() -> Path:
    custom = os.environ.get("SCHEMSYNC_CONF", "").strip()
    if custom:
        return Path(custom).expanduser().resolve()
    return (Path(__file__).resolve().parent / "conf.txt").resolve()


def _pick(conf: dict[str, str], env_name: str, conf_keys: tuple[str, ...], default: str) -> str:
    env_val = os.environ.get(env_name)
    if env_val is not None and str(env_val).strip() != "":
        return str(env_val).strip()
    for ck in conf_keys:
        if ck in conf:
            return conf[ck]
    return default


@dataclass(frozen=True)
class BrokerSettings:
    host: str
    port: int
    data_dir: Path
    api_key: str
    backup_hours: float
    conf_path: Path


def load_settings() -> BrokerSettings:
    conf_path = _conf_path()
    conf = _load_conf_txt(conf_path)

    host = _pick(conf, "SCHEMSYNC_HOST", ("host", "bind", "listen_host"), "0.0.0.0")
    port_s = _pick(conf, "SCHEMSYNC_PORT", ("port",), "8756")
    try:
        port = int(port_s)
    except ValueError:
        port = 8756

    data_raw = _pick(conf, "SCHEMSYNC_DATA", ("data_dir", "data", "datadir"), "data")
    data_dir = Path(data_raw).expanduser()
    if not data_dir.is_absolute():
        data_dir = (Path(__file__).resolve().parent / data_dir).resolve()

    api_key = _pick(conf, "SCHEMSYNC_API_KEY", ("api_key", "apikey", "key"), "change-me-in-production")

    backup_s = _pick(conf, "SCHEMSYNC_BACKUP_HOURS", ("backup_hours", "backup_interval_hours"), "12")
    try:
        backup_hours = float(backup_s)
    except ValueError:
        backup_hours = 12.0

    return BrokerSettings(
        host=host,
        port=port,
        data_dir=data_dir,
        api_key=api_key,
        backup_hours=backup_hours,
        conf_path=conf_path,
    )


SETTINGS = load_settings()
DATA_DIR = SETTINGS.data_dir
SCHEMATICS_DIR = DATA_DIR / "schematics"
BACKUPS_DIR = DATA_DIR / "backups"
API_KEY = SETTINGS.api_key
BACKUP_INTERVAL_HOURS = SETTINGS.backup_hours


def require_api_key(x_api_key: Annotated[Optional[str], Header()] = None) -> None:
    if not API_KEY:
        return
    if not x_api_key or x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")


def safe_relative_path(raw: str) -> Path:
    p = Path(raw.replace("\\", "/")).as_posix()
    parts = Path(p).parts
    if ".." in parts or p.startswith("/"):
        raise HTTPException(status_code=400, detail="Invalid path")
    return Path(p)


app = FastAPI(title="SchemSync Broker", version="1.0.0")
_ws_clients: set[WebSocket] = set()


async def broadcast_schematic(path: str) -> None:
    msg = {"event": "schematic_updated", "path": path.replace("\\", "/")}
    dead: list[WebSocket] = []
    for ws in list(_ws_clients):
        try:
            await ws.send_json(msg)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _ws_clients.discard(ws)


async def broadcast_repo_resync() -> None:
    """Tell all game servers to run a full broker pull (e.g. after git sync uploaded many files)."""
    msg = {"event": "repo_resync"}
    dead: list[WebSocket] = []
    for ws in list(_ws_clients):
        try:
            await ws.send_json(msg)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _ws_clients.discard(ws)


def _mtime_ms(path: Path) -> int:
    return int(path.stat().st_mtime * 1000)


@app.on_event("startup")
async def startup() -> None:
    SCHEMATICS_DIR.mkdir(parents=True, exist_ok=True)
    BACKUPS_DIR.mkdir(parents=True, exist_ok=True)
    asyncio.create_task(backup_loop())


async def backup_loop() -> None:
    while True:
        try:
            ts = time.strftime("%Y%m%d-%H%M%S")
            out = BACKUPS_DIR / f"schematics-{ts}.zip"
            with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zf:
                if SCHEMATICS_DIR.is_dir():
                    for f in SCHEMATICS_DIR.rglob("*"):
                        if f.is_file():
                            arc = f.relative_to(SCHEMATICS_DIR).as_posix()
                            zf.write(f, arcname=arc)
        except Exception:
            pass
        await asyncio.sleep(max(3600.0, BACKUP_INTERVAL_HOURS * 3600.0))


@app.get("/health")
def health() -> dict:
    return {"ok": True, "conf": str(SETTINGS.conf_path)}


@app.get("/v1/list", dependencies=[Depends(require_api_key)])
def list_schematics() -> list:
    items: list[dict] = []
    if SCHEMATICS_DIR.is_dir():
        for f in SCHEMATICS_DIR.rglob("*"):
            if f.is_file():
                rel = f.relative_to(SCHEMATICS_DIR).as_posix()
                items.append({"path": rel, "mtime_ms": _mtime_ms(f), "size": f.stat().st_size})
    return items


@app.get("/v1/file/{full_path:path}", dependencies=[Depends(require_api_key)])
def get_file(full_path: str) -> FileResponse:
    rel = safe_relative_path(full_path)
    target = (SCHEMATICS_DIR / rel).resolve()
    if not str(target).startswith(str(SCHEMATICS_DIR.resolve())) or not target.is_file():
        raise HTTPException(status_code=404, detail="Not found")
    ms = _mtime_ms(target)
    return FileResponse(
        target,
        media_type="application/octet-stream",
        headers={"X-Mtime-Ms": str(ms)},
    )


@app.post("/v1/upload", dependencies=[Depends(require_api_key)])
async def upload(
    path: Annotated[str, Form()],
    file: Annotated[UploadFile, File()],
    x_client_mtime_ms: Annotated[Optional[str], Header()] = None,
    x_skip_ws_broadcast: Annotated[Optional[str], Header()] = None,
) -> dict:
    rel = safe_relative_path(path)
    dest = (SCHEMATICS_DIR / rel).resolve()
    if not str(dest).startswith(str(SCHEMATICS_DIR.resolve())):
        raise HTTPException(status_code=400, detail="Invalid path")
    dest.parent.mkdir(parents=True, exist_ok=True)
    data = await file.read()
    dest.write_bytes(data)
    if x_client_mtime_ms:
        try:
            ms = int(x_client_mtime_ms) / 1000.0
            os.utime(dest, (ms, ms))
        except Exception:
            pass
    p = rel.as_posix()
    if x_skip_ws_broadcast != "1":
        await broadcast_schematic(p)
    return {"ok": True, "path": p}


@app.post("/v1/notify/repo-resync", dependencies=[Depends(require_api_key)])
async def notify_repo_resync() -> dict:
    """After bulk uploads (e.g. post-git), broadcast once so all servers run a full broker sync."""
    await broadcast_repo_resync()
    return {"ok": True}


@app.post("/v1/hook/plugin", dependencies=[Depends(require_api_key)])
async def hook_plugin(body: dict) -> Response:
    """Optional: plugin notifies that something changed locally (broadcast to other subscribers)."""
    path = str(body.get("path", "")).replace("\\", "/")
    if path:
        await broadcast_schematic(path)
    return Response(status_code=204)


@app.websocket("/v1/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    token = ws.query_params.get("token")
    if API_KEY and token != API_KEY:
        await ws.close(code=4401)
        return
    await ws.accept()
    _ws_clients.add(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        _ws_clients.discard(ws)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host=SETTINGS.host, port=SETTINGS.port, reload=False)
