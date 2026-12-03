import asyncio
import base64
import hashlib
import http.cookiejar
import io
import json
import logging
import os
import re
import shutil
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import python_socks
import qrcode
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel
from telethon import TelegramClient, events
from telethon.errors import SessionPasswordNeededError
from telethon.tl.types import InputMessagesFilterDocument

# ======================== Paths & Constants ========================

CONFIG_DIR = Path(os.getenv("CONFIG_DIR", "/config"))
CONFIG_PATH = CONFIG_DIR / "config.json"
HISTORY_PATH = CONFIG_DIR / "history.json"
STATE_PATH = CONFIG_DIR / "state.json"
SESSION_PATH = CONFIG_DIR / "tg_user"
DATA_ROOT = Path(os.getenv("DATA_ROOT", "/data"))
TMP_DIR = Path("/tmp/momo_kit_tmp")
APP_DIR = Path(__file__).parent
HOST_CLOUDNAS_PREFIX = os.environ.get("HOST_CLOUDNAS_PREFIX", "/path/to/CloudNas").rstrip("/")

DEFAULT_CONFIG: dict[str, Any] = {
    # 自动整理基础配置
    "enabled": False,
    "dry_run": False,
    "scan_interval": 60,
    "settle_seconds": 10,
    "ltx_enabled": False,
    "ltx_input_dir": "",
    "scrape_watch_dir": "",
    "min_video_mb": 100,
    "video_exts": [".mp4", ".mkv"],
    "clean_ltx_junk": True,
    "sort_enabled": False,
    "scrape_done_dir": "",
    "target_uncensored": "",
    "target_maid": "",
    "target_ob": "",
    "target_normal": "",
    "crack_exclude_keywords": [],
    "uncensored_keywords": [],
    "maid_keywords": [],
    "ob_keywords": [],
    # MOMO 连接与洗版配置
    "momo_url": "http://127.0.0.1:8022",
    "momo_username": "admin",
    "momo_password": "",
    "upgrade_recycle_dir": "",
    "upgrade_cd2_path": "",
    "upgrade_ignored_codes": [],
    "upgrade_done_codes": [],
    # 订阅目录查 LTX 配置
    "subcheck_dir": "",
    "subcheck_cd2_path": "",
    # TG CSV 监控与通知配置
    "csv_enabled": True,
    "api_id": 0,
    "api_hash": "",
    "proxy_enabled": False,
    "proxy_type": "socks5",
    "proxy_host": "",
    "proxy_port": 7891,
    "watch_chats": [],
    "sender_usernames": [],
    "sender_ids": [],
    "file_name_pattern": r"(ltx|x1080x).*\.csv$",
    "update_existing": False,
    "auto_push": False,
    "sync_emby": True,
    "auto_reply_enabled": False,
    "auto_reply_text": "收到，已导入",
    "notify_enabled": False,
    "notify_bot_token": "",
    "notify_chat_id": "",
}

UNCENSORED_NUM_PATTERNS: list[re.Pattern[str]] = []
MAID_REGEX: re.Pattern[str] | None = None
OB_REGEX: re.Pattern[str] | None = None

# ======================== Logging & Locks ========================

log_lock = threading.Lock()
config_lock = threading.Lock()
history_lock = threading.Lock()
scan_lock = threading.Lock()
wake_event = threading.Event()
last_scan_info: dict[str, Any] = {"time": None, "status": "初始化"}
log_buffer: deque[str] = deque(maxlen=500)


class RingHandler(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        msg = self.format(record)
        with log_lock:
            log_buffer.append(msg)


log = logging.getLogger("momo-kit")
log.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
_sh = logging.StreamHandler()
_sh.setFormatter(_fmt)
_rh = RingHandler()
_rh.setFormatter(_fmt)
log.addHandler(_sh)
log.addHandler(_rh)


# ======================== Persistence ========================


def ensure_dirs() -> None:
    CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    TMP_DIR.mkdir(parents=True, exist_ok=True)


def load_config() -> dict[str, Any]:
    ensure_dirs()
    with config_lock:
        if CONFIG_PATH.exists():
            try:
                saved = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
                return {**DEFAULT_CONFIG, **saved}
            except Exception as e:
                log.error("[系统] 读取配置文件失败，使用默认配置: %s", e)
        return dict(DEFAULT_CONFIG)


def save_config(new_cfg: dict[str, Any]) -> dict[str, Any]:
    ensure_dirs()
    with config_lock:
        existing: dict[str, Any] = {}
        if CONFIG_PATH.exists():
            try:
                existing = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            except Exception:
                existing = {}
        merged = {**DEFAULT_CONFIG, **existing, **new_cfg}
        merged["scan_interval"] = max(10, int(merged.get("scan_interval", 60)))
        merged["settle_seconds"] = max(0, int(merged.get("settle_seconds", 10)))
        merged["min_video_mb"] = max(1, int(merged.get("min_video_mb", 100)))
        merged["api_id"] = int(merged.get("api_id") or 0)
        merged["proxy_port"] = int(merged.get("proxy_port") or 7891)
        for key in (
            "video_exts", "crack_exclude_keywords", "uncensored_keywords",
            "maid_keywords", "ob_keywords", "watch_chats", "sender_usernames", "sender_ids",
        ):
            val = merged.get(key, [])
            if isinstance(val, str):
                merged[key] = [x.strip() for x in re.split(r"[,，\n]+", val) if x.strip()]
        merged["video_exts"] = [
            x.lower() if x.startswith(".") else f".{x.lower()}"
            for x in merged["video_exts"]
        ]
        CONFIG_PATH.write_text(json.dumps(merged, ensure_ascii=False, indent=2), encoding="utf-8")
        return merged


def load_history() -> dict[str, list[dict[str, Any]]]:
    with history_lock:
        if HISTORY_PATH.exists():
            try:
                data = json.loads(HISTORY_PATH.read_text(encoding="utf-8"))
                return {
                    "ltx": data.get("ltx", []),
                    "sort": data.get("sort", []),
                    "upgrade": data.get("upgrade", []),
                    "csv": data.get("csv", []),
                    "subcheck": data.get("subcheck", []),
                }
            except Exception as e:
                log.error("[系统] 读取历史记录失败: %s", e)
        return {"ltx": [], "sort": [], "upgrade": [], "csv": [], "subcheck": []}


def append_history(kind: str, entry: dict[str, Any]) -> None:
    ensure_dirs()
    with history_lock:
        data: dict[str, list[dict[str, Any]]] = {"ltx": [], "sort": [], "upgrade": [], "csv": [], "subcheck": []}
        if HISTORY_PATH.exists():
            try:
                loaded = json.loads(HISTORY_PATH.read_text(encoding="utf-8"))
                for k in data:
                    data[k] = loaded.get(k, [])
            except Exception:
                pass
        items = data.get(kind, [])
        items.insert(0, entry)
        data[kind] = items[:500]
        HISTORY_PATH.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def clear_history(kind: str | None = None) -> None:
    ensure_dirs()
    with history_lock:
        data: dict[str, list[dict[str, Any]]] = {"ltx": [], "sort": [], "upgrade": [], "csv": [], "subcheck": []}
        if HISTORY_PATH.exists():
            try:
                loaded = json.loads(HISTORY_PATH.read_text(encoding="utf-8"))
                for k in data:
                    data[k] = loaded.get(k, [])
            except Exception:
                pass
        if kind in data:
            data[kind] = []
        else:
            data = {"ltx": [], "sort": [], "upgrade": [], "csv": [], "subcheck": []}
        HISTORY_PATH.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def load_state() -> dict[str, list[str]]:
    if STATE_PATH.exists():
        try:
            data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
            return {
                "msg_keys": list(data.get("msg_keys", [])),
                "file_hashes": list(data.get("file_hashes", [])),
            }
        except Exception:
            pass
    return {"msg_keys": [], "file_hashes": []}


def save_state(state: dict[str, list[str]]) -> None:
    ensure_dirs()
    state["msg_keys"] = state["msg_keys"][-2000:]
    state["file_hashes"] = state["file_hashes"][-2000:]
    STATE_PATH.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


# ======================== Module 1: Auto Sorter ========================


def is_settled(path: Path, now: float, settle_seconds: int) -> bool:
    try:
        if path.is_file():
            stat = path.stat()
            return (now - stat.st_mtime) >= settle_seconds and stat.st_size > 0
        if (now - path.stat().st_mtime) < settle_seconds:
            return False
        for root, _, files in os.walk(path):
            root_p = Path(root)
            if (now - root_p.stat().st_mtime) < settle_seconds:
                return False
            for f in files:
                stat = (root_p / f).stat()
                if stat.st_size == 0 or (now - stat.st_mtime) < settle_seconds:
                    return False
        return True
    except OSError as e:
        log.warning("[整理] 检查静默状态失败 %s: %s", path, e)
        return False


def safe_rename(src: Path, dst: Path, dry_run: bool) -> bool:
    if dst.exists():
        log.warning("[整理] 目标已存在，跳过移动: %s -> %s", src, dst)
        return False
    if dry_run:
        log.info("[整理] [预览模式] 将移动: %s -> %s", src, dst)
        return True
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.rename(src, dst)
        log.info("[整理] 已移动: %s -> %s", src, dst)
        return True
    except OSError as e:
        log.error("[整理] 移动失败（请确认源和目标在同一 115 挂载内）%s -> %s: %s", src, dst, e)
        return False


def process_ltx_folder(cfg: dict[str, Any], manual: bool = False) -> None:
    ltx_dir = Path(cfg["ltx_input_dir"])
    watch_dir = Path(cfg["scrape_watch_dir"])
    if not ltx_dir.exists():
        log.warning("[整理] LTX 来源目录不存在（请检查路径或 CD2 挂载）: %s", ltx_dir)
        return

    now = time.time()
    settle_seconds = int(cfg["settle_seconds"])
    min_bytes = int(cfg["min_video_mb"]) * 1024 * 1024
    video_exts = set(cfg["video_exts"])
    dry_run = bool(cfg["dry_run"])
    clean_junk = bool(cfg.get("clean_ltx_junk", True))

    found_count = 0
    for root, _, files in os.walk(ltx_dir, topdown=False):
        root_path = Path(root)
        moved_in_dir = False
        pending_big_video = False

        for fname in files:
            src = root_path / fname
            if src.suffix.lower() not in video_exts:
                continue
            found_count += 1
            try:
                stat = src.stat()
            except OSError as e:
                log.warning("[整理] 读取文件状态失败 %s: %s", src.name, e)
                continue

            age = now - stat.st_mtime
            if stat.st_size < min_bytes:
                if clean_junk and age >= settle_seconds and root_path == ltx_dir:
                    if dry_run:
                        log.info("[整理] [预览] 将删除小广告视频 (%.1f MB): %s", stat.st_size / 1048576, src.name)
                    else:
                        try:
                            src.unlink()
                            log.info("[整理] 已删除小广告视频 (%.1f MB): %s", stat.st_size / 1048576, src.name)
                        except OSError as e:
                            log.warning("[整理] 删除小视频失败 %s: %s", src.name, e)
                else:
                    log.info("[整理] 跳过小视频 (%.1f MB < %d MB): %s", stat.st_size / 1048576, cfg["min_video_mb"], src.name)
                continue

            if age < settle_seconds:
                pending_big_video = True
                log.info("[整理] 等待静默期 (%ds/%ds): %s", int(age), settle_seconds, src.name)
                continue

            new_name = f"{src.stem}-LTX{src.suffix}" if "LTX" not in src.stem.upper() else src.name
            dst = watch_dir / new_name
            if safe_rename(src, dst, dry_run):
                moved_in_dir = True
                append_history("ltx", {
                    "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "old_name": src.name,
                    "new_name": new_name,
                    "src": str(src),
                    "dst": str(dst),
                    "dry_run": dry_run,
                })

        if root_path != ltx_dir:
            if clean_junk and not pending_big_video and (moved_in_dir or is_settled(root_path, now, settle_seconds)):
                try:
                    remaining = list(root_path.iterdir())
                except OSError:
                    remaining = []
                if remaining:
                    if dry_run:
                        log.info("[整理] [预览] 将清理残留目录 (%d 项): %s", len(remaining), root_path.name)
                    else:
                        try:
                            shutil.rmtree(root_path)
                            log.info("[整理] 已清理残留广告/小文件目录 (%d 项): %s", len(remaining), root_path.name)
                        except OSError as e:
                            log.warning("[整理] 清理目录失败 %s: %s", root_path.name, e)
                elif not dry_run:
                    try:
                        root_path.rmdir()
                    except OSError:
                        pass
            elif not dry_run:
                try:
                    if not any(root_path.iterdir()):
                        root_path.rmdir()
                except OSError:
                    pass

    if found_count == 0 and manual:
        log.info("[整理] LTX 目录暂无待处理视频: %s", ltx_dir)


def extract_nfo_metadata(nfo_path: Path) -> dict[str, Any]:
    raw = nfo_path.read_text(encoding="utf-8", errors="replace").lstrip("\ufeff").strip()
    root = None
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        cleaned = raw
        if "</movie>" in cleaned:
            cleaned = cleaned[: cleaned.index("</movie>") + len("</movie>")]
        cleaned = re.sub(r"&(?!amp;|lt;|gt;|quot;|apos;|#\d+;|#x[0-9a-fA-F]+;)", "&amp;", cleaned)
        try:
            root = ET.fromstring(cleaned)
        except ET.ParseError:
            root = None

    if root is not None:
        def get_text(tag: str) -> str:
            el = root.find(tag)
            return el.text.strip() if el is not None and el.text else ""

        def get_all(tag: str) -> list[str]:
            return [el.text.strip() for el in root.findall(tag) if el.text and el.text.strip()]
    else:
        log.warning("[整理] NFO XML 格式不规范，已启用正则容错解析: %s", nfo_path.name)

        def get_text(tag: str) -> str:
            m = re.search(rf"<{tag}\b[^>]*>(.*?)</{tag}>", raw, re.DOTALL | re.IGNORECASE)
            return m.group(1).strip() if m else ""

        def get_all(tag: str) -> list[str]:
            return [
                m.strip()
                for m in re.findall(rf"<{tag}\b[^>]*>(.*?)</{tag}>", raw, re.DOTALL | re.IGNORECASE)
                if m.strip()
            ]

    return {
        "title": get_text("title"),
        "originaltitle": get_text("originaltitle"),
        "series": get_text("series"),
        "studio": get_text("studio"),
        "num": get_text("num"),
        "plot": get_text("plot"),
        "outline": get_text("outline"),
        "genres": get_all("genre"),
        "tags": get_all("tag"),
    }


def classify_movie(folder: Path, meta: dict[str, Any], cfg: dict[str, Any]) -> tuple[str, Path, str]:
    folder_text = folder.name.lower()
    tags_text = " ".join(meta["genres"] + meta["tags"] + [meta["studio"]]).lower()
    title_text = " ".join([
        meta["title"], meta["originaltitle"], meta["series"],
        meta.get("plot", ""), meta.get("outline", ""),
        " ".join(meta["genres"]), " ".join(meta["tags"]),
    ])
    title_lower = title_text.lower()
    num_text = meta["num"] or folder.name

    crack_hit = next((k for k in cfg["crack_exclude_keywords"] if k.lower() in folder_text or k.lower() in tags_text), None)
    if not crack_hit:
        unc_hit = next((k for k in cfg["uncensored_keywords"] if k.lower() in tags_text), None)
        if unc_hit:
            return "分类A", Path(cfg["target_uncensored"]), f"标签/厂商命中: {unc_hit}"
        num_hit = next((p.search(num_text) for p in UNCENSORED_NUM_PATTERNS if p.search(num_text)), None)
        if num_hit:
            return "分类A", Path(cfg["target_uncensored"]), f"规则命中: {num_hit.group(0)}"

    maid_hit = next((k for k in cfg["maid_keywords"] if k.lower() in title_lower), None)
    if maid_hit:
        return "分类B", Path(cfg["target_maid"]), f"命中关键词: {maid_hit}"
    maid_re_hit = MAID_REGEX.search(title_text) if MAID_REGEX else None
    if maid_re_hit:
        return "分类B", Path(cfg["target_maid"]), f"命中扩展词: {maid_re_hit.group(0)}"

    ob_hit = next((k for k in cfg["ob_keywords"] if k.lower() in title_lower), None)
    if ob_hit:
        return "分类C", Path(cfg["target_ob"]), f"命中关键词: {ob_hit}"
    ob_re_hit = OB_REGEX.search(title_text) if OB_REGEX else None
    if ob_re_hit:
        return "分类C", Path(cfg["target_ob"]), f"命中扩展词: {ob_re_hit.group(0)}"

    reason = f"已排除({crack_hit})，归入默认库" if crack_hit else "未命中特殊关键词（兜底）"
    return "默认库", Path(cfg["target_normal"]), reason


def process_scraped_folders(cfg: dict[str, Any]) -> None:
    done_dir = Path(cfg["scrape_done_dir"])
    if not done_dir.exists():
        log.warning("[整理] 刮削输出目录不存在（请检查路径或 CD2 挂载）: %s", done_dir)
        return

    now = time.time()
    scrape_settle = max(int(cfg["settle_seconds"]), 60)
    video_exts = set(cfg["video_exts"])
    dry_run = bool(cfg["dry_run"])

    for item in sorted(done_dir.iterdir()):
        if not item.is_dir():
            continue
        nfo_files = list(item.glob("*.nfo"))
        has_video = any(p.is_file() and p.suffix.lower() in video_exts for p in item.iterdir())
        if not nfo_files or not has_video:
            continue
        if not is_settled(item, now, scrape_settle):
            log.info("[整理] 刮削目录等待静默期 (%ds): %s", scrape_settle, item.name)
            continue

        try:
            nfo_raw = nfo_files[0].read_text(encoding="utf-8", errors="replace")
            if "</movie>" not in nfo_raw.lower():
                log.info("[整理] NFO 尚未写入完成，等待下次扫描: %s", item.name)
                continue
            meta = extract_nfo_metadata(nfo_files[0])
        except Exception as e:
            log.error("[整理] 解析 NFO 失败 %s: %s", nfo_files[0], e)
            continue

        category_name, target_root, reason = classify_movie(item, meta, cfg)
        dst = target_root / item.name
        log.info("[整理] 识别分类 [%s] (%s) <- %s", category_name, reason, item.name)
        if safe_rename(item, dst, dry_run):
            append_history("sort", {
                "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "category": category_name,
                "reason": reason,
                "title": meta["title"][:60],
                "src": str(item),
                "dst": str(dst),
                "dry_run": dry_run,
            })


def run_sorter_once(force: bool = False) -> None:
    if not scan_lock.acquire(blocking=False):
        return
    try:
        cfg = load_config()
        if not cfg["enabled"] and not force:
            last_scan_info["status"] = "已暂停"
            return
        last_scan_info["status"] = "扫描中"
        if cfg["ltx_enabled"]:
            process_ltx_folder(cfg, manual=force)
        if cfg["sort_enabled"]:
            process_scraped_folders(cfg)
        last_scan_info["time"] = time.strftime("%Y-%m-%d %H:%M:%S")
        last_scan_info["status"] = "运行中" if cfg["enabled"] else "已暂停"
    except Exception as e:
        log.exception("[整理] 扫描任务异常: %s", e)
        last_scan_info["status"] = f"异常: {e}"
    finally:
        scan_lock.release()


def sorter_worker_loop() -> None:
    log.info("[整理] 后台定时扫描线程已启动")
    while True:
        run_sorter_once(force=False)
        cfg = load_config()
        wake_event.wait(timeout=int(cfg["scan_interval"]))
        wake_event.clear()


# ======================== Module 2: LTX Upgrader ========================

_emby_cfg_cache: dict[str, Any] = {"data": None, "ts": 0.0}


def _momo_opener(cfg: dict[str, Any]) -> tuple[urllib.request.OpenerDirector, str]:
    base_url = (cfg.get("momo_url") or "http://127.0.0.1:8022").rstrip("/")
    username = (cfg.get("momo_username") or "admin").strip()
    password = cfg.get("momo_password") or ""
    if not password:
        raise RuntimeError("请先在「系统设置」中填写 MOMO 管理员密码并保存")

    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPCookieProcessor(cj),
    )
    login_body = json.dumps({"username": username, "password": password, "remember_me": True}).encode("utf-8")
    req = urllib.request.Request(
        f"{base_url}/api/auth/login",
        data=login_body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with opener.open(req, timeout=15) as resp:
        res = json.loads(resp.read().decode("utf-8"))
        if not res.get("success"):
            raise RuntimeError(f"MOMO 登录失败: {res.get('message') or res}")
    return opener, base_url


def _momo_json(opener: urllib.request.OpenerDirector, url: str, payload: dict | None = None, timeout: int = 30) -> dict[str, Any]:
    if payload is not None:
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
    else:
        req = urllib.request.Request(url, method="GET")
    try:
        with opener.open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")[:300]
        raise RuntimeError(f"HTTP {e.code}: {detail}")


def _get_emby_config(opener: urllib.request.OpenerDirector, base_url: str) -> dict[str, Any] | None:
    now = time.time()
    if _emby_cfg_cache["data"] and (now - _emby_cfg_cache["ts"]) < 300:
        return _emby_cfg_cache["data"]
    try:
        res = _momo_json(opener, f"{base_url}/api/emby/config", timeout=10)
        data = res.get("data") or {}
        if data.get("url") and data.get("api_key") and data.get("user_id"):
            _emby_cfg_cache["data"] = data
            _emby_cfg_cache["ts"] = now
            return data
    except Exception as e:
        log.warning("[洗版] 从 MOMO 获取 Emby 配置失败: %s", e)
    return None


def _map_emby_path_to_container_folder(media_path: str) -> tuple[str, str, bool]:
    """将 Emby 返回的 115 媒体路径或 .strm 路径映射到容器内 /data/CloudDrive/115/... 真实影片目录"""
    if not media_path:
        return "", "", False

    candidates: list[Path] = []
    if media_path.startswith(HOST_CLOUDNAS_PREFIX + "/"):
        rel = media_path[len(HOST_CLOUDNAS_PREFIX):]
        candidates.append(Path(f"{DATA_ROOT}{rel}").parent)
    elif media_path.startswith("/data/115-"):
        # 例如 /data/115-媒体库/分类目录/影片目录/DEMO-001.strm -> /data/CloudDrive/115/媒体库/分类目录/影片目录
        rest = media_path[len("/data/115-"):]
        candidates.append((DATA_ROOT / "CloudDrive" / "115" / rest).parent)
    elif media_path.startswith("/data/115/"):
        rest = media_path[len("/data/115/"):]
        candidates.append((DATA_ROOT / "CloudDrive" / "115" / rest).parent)

    for c_parent in candidates:
        if len(c_parent.parts) >= 5:
            return str(c_parent), c_parent.name, True

    return "", "", False


def _fetch_emby_item_info(emby_cfg: dict[str, Any] | None, item_id: str | None) -> dict[str, Any]:
    empty = {
        "emby_name": "",
        "old_media_path": "",
        "old_size_bytes": 0,
        "old_size_text": "",
        "old_folder_container": "",
        "old_folder_name": "",
        "in_cloudnas": False,
    }
    if not emby_cfg or not item_id:
        return empty
    try:
        eurl = emby_cfg["url"].rstrip("/")
        uid = emby_cfg["user_id"]
        key = emby_cfg["api_key"]
        req = urllib.request.Request(f"{eurl}/emby/Users/{uid}/Items/{item_id}?api_key={key}")
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=8) as resp:
            d = json.loads(resp.read().decode("utf-8"))
        sources = d.get("MediaSources") or []
        media_path = (sources[0].get("Path") if sources else "") or d.get("Path") or ""
        size_bytes = int((sources[0].get("Size") if sources else 0) or 0)
        size_text = f"{size_bytes / (1024**3):.2f} GB" if size_bytes > 0 else ""

        c_folder, folder_name, in_cloudnas = _map_emby_path_to_container_folder(media_path)
        if not in_cloudnas and d.get("Path") and d.get("Path") != media_path:
            c_folder, folder_name, in_cloudnas = _map_emby_path_to_container_folder(d["Path"])

        return {
            "emby_name": d.get("Name") or "",
            "old_media_path": media_path,
            "old_size_bytes": size_bytes,
            "old_size_text": size_text,
            "old_folder_container": c_folder,
            "old_folder_name": folder_name,
            "in_cloudnas": in_cloudnas,
        }
    except Exception:
        return empty


def _extract_ltx_filename(magnets: list[str]) -> str:
    for m in magnets or []:
        if m.lower().startswith("ed2k://|file|"):
            parts = m.split("|")
            if len(parts) >= 3:
                return parts[2]
    return ""


def get_upgrade_candidates(
    page: int = 1,
    page_size: int = 20,
    search: str = "",
    show_ignored: bool = False,
    show_done: bool = False,
) -> dict[str, Any]:
    cfg = load_config()
    opener, base_url = _momo_opener(cfg)
    page = max(1, page)
    page_size = max(1, min(50, page_size))
    ignored_set = {c.upper() for c in cfg.get("upgrade_ignored_codes", [])}
    done_set = {c.upper() for c in cfg.get("upgrade_done_codes", [])}

    def _fetch_source(extra_params: list[tuple[str, str]], require_ltx_text: bool = False) -> tuple[list[dict[str, Any]], int]:
        collected: list[dict[str, Any]] = []
        mp = 1
        src_total = 0
        while mp <= 20:
            params = list(extra_params) + [
                ("emby_status", "in"),
                ("emby_badge_missing", "LTX破解"),
                ("page", str(mp)),
                ("page_size", "100"),
            ]
            if search.strip():
                params.append(("q", search.strip()))
            qs = urllib.parse.urlencode(params)
            res = _momo_json(opener, f"{base_url}/api/magnets?{qs}", timeout=25)
            if not res.get("success"):
                raise RuntimeError(f"查询 MOMO 失败: {res}")
            data = res.get("data") or {}
            batch = data.get("data") or []
            src_total = int(data.get("total") or 0)
            if not batch:
                break
            for it in batch:
                if require_ltx_text:
                    title_l = (it.get("title") or "").lower()
                    fn_l = _extract_ltx_filename(it.get("magnets") or []).lower()
                    if "ltx" not in title_l and "ltx" not in fn_l:
                        continue
                collected.append(it)
            if mp * 100 >= src_total or len(batch) < 100:
                break
            mp += 1
        return collected, src_total

    ltx_rows, ltx_total = _fetch_source([("source_site", "ltx")], require_ltx_text=False)
    try:
        hd_rows, hd_total = _fetch_source([("source_site", "agaghhh"), ("forum_id", "hd_cracked")], require_ltx_text=True)
    except Exception:
        hd_rows, hd_total = [], 0

    momo_total = ltx_total + hd_total

    def _upg_rank(r: dict[str, Any]) -> tuple[int, float, int]:
        fn = _extract_ltx_filename(r.get("magnets") or []).lower()
        title_l = (r.get("title") or "").lower()
        is_4k = 1 if ("4k" in fn or "60fps" in fn or "4k" in title_l or "60fps" in title_l) else 0
        is_ltx_site = 1 if (r.get("source_site") or "").lower() == "ltx" else 0
        return (is_4k, _parse_size_gb(r.get("size") or ""), is_ltx_site)

    best_by_code: dict[str, dict[str, Any]] = {}
    code_order: list[str] = []
    for it in ltx_rows + hd_rows:
        code = (it.get("code") or "").strip().upper()
        if not code:
            continue
        if code in ignored_set and not show_ignored:
            continue
        if code in done_set and not show_done:
            continue
        if code not in best_by_code:
            best_by_code[code] = it
            code_order.append(code)
        elif _upg_rank(it) > _upg_rank(best_by_code[code]):
            best_by_code[code] = it

    all_filtered: list[dict[str, Any]] = [best_by_code[c] for c in code_order]

    total = len(all_filtered)
    total_pages = max(1, (total + page_size - 1) // page_size)
    if page > total_pages:
        page = total_pages
    start = (page - 1) * page_size
    page_raw = all_filtered[start : start + page_size]

    emby_cfg = _get_emby_config(opener, base_url)
    with ThreadPoolExecutor(max_workers=8) as pool:
        emby_infos = list(pool.map(lambda it: _fetch_emby_item_info(emby_cfg, it.get("emby_item_id")), page_raw))

    items = []
    for it, einfo in zip(page_raw, emby_infos):
        code = (it.get("code") or "").strip()
        magnets = it.get("magnets") or []
        ltx_filename = _extract_ltx_filename(magnets)
        src_site = (it.get("source_site") or "").lower()
        src_label = "1080·高清破解" if src_site == "agaghhh" else "LTX"
        items.append({
            "id": it.get("id"),
            "code": code,
            "title": it.get("title") or "",
            "size": it.get("size") or "",
            "source_label": src_label,
            "cover_url": it.get("cover_url") or "",
            "magnet_url": magnets[0] if magnets else "",
            "ltx_filename": ltx_filename,
            "is_4k": "4k" in ltx_filename.lower() or "60fps" in ltx_filename.lower(),
            "emby_item_id": it.get("emby_item_id") or "",
            "emby_badges": [b.get("label", "") for b in (it.get("emby_badges") or [])],
            "ignored": code.upper() in ignored_set,
            "upgraded": code.upper() in done_set,
            **einfo,
        })

    return {
        "ok": True,
        "total": total,
        "momo_total": momo_total,
        "page": page,
        "page_size": page_size,
        "items": items,
        "ignored_count": len(ignored_set),
        "done_count": len(done_set),
    }


def execute_upgrade_items(items: list[dict[str, Any]]) -> dict[str, Any]:
    cfg = load_config()
    recycle_str = (cfg.get("upgrade_recycle_dir") or "").strip()
    if not recycle_str:
        raise RuntimeError("请先选择「旧版影片移动目标目录」并保存配置")

    recycle_dir = Path(recycle_str).resolve()
    root_resolved = DATA_ROOT.resolve()
    if recycle_dir != root_resolved and root_resolved not in recycle_dir.parents:
        raise RuntimeError("旧版影片移动目标目录必须位于 /data 挂载目录内")

    opener, base_url = _momo_opener(cfg)
    cd2_custom_path = (cfg.get("upgrade_cd2_path") or "").strip()
    dry_run = bool(cfg.get("dry_run", False))
    done_codes = list(cfg.get("upgrade_done_codes", []))
    done_upper = {c.upper() for c in done_codes}

    results = []
    ok_count = 0
    fail_count = 0

    for it in items:
        code = (it.get("code") or "").strip()
        magnet_id = it.get("id")
        magnet_url = (it.get("magnet_url") or "").strip()
        title = (it.get("title") or code).strip()
        old_folder_str = (it.get("old_folder_container") or "").strip()

        if not magnet_url:
            fail_count += 1
            results.append({"code": code, "ok": False, "message": "缺少 LTX 磁力/ed2k 链接"})
            continue

        try:
            if dry_run:
                log.info("[洗版] [预览] 将推送 LTX 到 CD2: %s (%s)", code, it.get("size", ""))
            else:
                push_payload: dict[str, Any] = {
                    "magnet_url": magnet_url,
                    "title": title,
                    "tags": ["LTX破解"],
                    "magnet_id": magnet_id,
                    "allow_default_path": True,
                }
                if cd2_custom_path:
                    push_payload["custom_path"] = cd2_custom_path
                push_res = _momo_json(opener, f"{base_url}/api/downloader/push-magnet-to-clouddrive", push_payload, timeout=30)
                if not push_res.get("success"):
                    raise RuntimeError(push_res.get("message") or push_res.get("detail") or str(push_res))
                log.info("[洗版] 已推送 LTX 到 CD2: %s", code)

            move_note = ""
            if old_folder_str:
                old_folder = Path(old_folder_str)
                if old_folder.exists() and old_folder.is_dir():
                    dst = recycle_dir / old_folder.name
                    if dst.exists():
                        dst = recycle_dir / f"{old_folder.name}_{time.strftime('%Y%m%d%H%M%S')}"
                    if dry_run:
                        move_note = f"[预览] 将移动旧目录 -> {dst}"
                        log.info("[洗版] [预览] 将移动旧目录: %s -> %s", old_folder, dst)
                    else:
                        recycle_dir.mkdir(parents=True, exist_ok=True)
                        os.rename(old_folder, dst)
                        move_note = f"旧版已移至: {dst}"
                        log.info("[洗版] 已移走旧版目录: %s -> %s", old_folder, dst)
                else:
                    move_note = f"CD2 已推送，但旧目录不存在（可能已移走）: {old_folder_str}"
                    log.warning("[洗版] %s: %s", code, move_note)
            else:
                move_note = "CD2 已推送（旧片不在 115 CloudNas 目录内，未自动移动旧文件）"
                log.warning("[洗版] %s: %s", code, move_note)

            ok_count += 1
            if not dry_run and code and code.upper() not in done_upper:
                done_codes.append(code.upper())
                done_upper.add(code.upper())

            append_history("upgrade", {
                "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "code": code,
                "ltx_size": it.get("size", ""),
                "old_size": it.get("old_size_text", ""),
                "old_folder": old_folder_str,
                "status": "success",
                "message": move_note,
                "dry_run": dry_run,
            })
            results.append({"code": code, "ok": True, "message": move_note})
        except Exception as e:
            fail_count += 1
            err_msg = f"推送 CD2 失败（旧文件未动）: {e}"
            log.error("[洗版] %s %s", code, err_msg)
            append_history("upgrade", {
                "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "code": code,
                "ltx_size": it.get("size", ""),
                "old_size": it.get("old_size_text", ""),
                "old_folder": old_folder_str,
                "status": "failed",
                "message": err_msg,
                "dry_run": dry_run,
            })
            results.append({"code": code, "ok": False, "message": err_msg})

    if not dry_run and ok_count > 0:
        save_config({"upgrade_done_codes": done_codes[-2000:]})

    return {"ok": True, "success_count": ok_count, "fail_count": fail_count, "results": results}


# ======================== Module 3: TG CSV Watcher & Notify ========================


async def momo_async_client(cfg: dict[str, Any]) -> httpx.AsyncClient:
    base_url = (cfg.get("momo_url") or "http://127.0.0.1:8022").rstrip("/")
    client = httpx.AsyncClient(base_url=base_url, timeout=httpx.Timeout(120.0, connect=15.0), trust_env=False)
    try:
        resp = await client.post(
            "/api/auth/login",
            json={
                "username": cfg.get("momo_username") or "admin",
                "password": cfg.get("momo_password") or "",
                "remember_me": True,
            },
        )
        if resp.status_code != 200:
            raise RuntimeError(f"MOMO 登录失败 HTTP {resp.status_code}: {resp.text[:200]}")
        data = resp.json()
        if not data.get("success"):
            raise RuntimeError(f"MOMO 登录被拒绝: {data.get('message') or data}")
        return client
    except Exception:
        await client.aclose()
        raise


async def import_csv_to_momo(file_path: Path, filename: str, cfg: dict[str, Any]) -> dict[str, Any]:
    client = await momo_async_client(cfg)
    try:
        params = {
            "submission_key": uuid.uuid4().hex,
            "update_existing": str(bool(cfg.get("update_existing", False))).lower(),
            "auto_push": str(bool(cfg.get("auto_push", False))).lower(),
            "sync_emby": str(bool(cfg.get("sync_emby", True))).lower(),
        }
        files = {"file": (filename, file_path.read_bytes(), "text/csv")}
        resp = await client.post("/api/data/import-jobs", params=params, files=files)
        if resp.status_code not in (200, 201, 202):
            raise RuntimeError(f"创建导入任务失败 HTTP {resp.status_code}: {resp.text[:300]}")
        job = resp.json()
        job_id = job.get("id") or (job.get("data") or {}).get("id")
        if not job_id:
            raise RuntimeError(f"MOMO 未返回任务 ID: {job}")

        log.info("[CSV] 已提交 MOMO 导入任务 #%s (%s)，等待处理完成...", job_id, filename)
        deadline = time.time() + 1800
        while time.time() < deadline:
            await asyncio.sleep(2.0)
            st_resp = await client.get(f"/api/data/import-jobs/{job_id}")
            if st_resp.status_code != 200:
                continue
            payload = st_resp.json()
            data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
            status = data.get("status", "")
            if status == "completed":
                stats = data.get("stats") or {}
                return {
                    "job_id": job_id,
                    "status": "completed",
                    "total": stats.get("total_records", 0),
                    "imported": stats.get("imported_records", 0),
                    "updated": stats.get("updated_records", 0),
                    "skipped": stats.get("skipped_records", 0),
                    "errors": stats.get("error_records", 0),
                }
            if status == "failed":
                raise RuntimeError(data.get("error") or data.get("message") or "MOMO 导入任务失败")
        raise RuntimeError("等待 MOMO 导入任务超时（超过 30 分钟）")
    finally:
        await client.aclose()


async def send_tg_notify(text: str, cfg: dict[str, Any], force: bool = False) -> tuple[bool, str]:
    if not force and not cfg.get("notify_enabled", False):
        return False, "通知未启用"
    token = (cfg.get("notify_bot_token") or "").strip()
    chat_id = (cfg.get("notify_chat_id") or "").strip()
    if not chat_id and tg_mgr.user_info:
        chat_id = str(tg_mgr.user_info.get("id", ""))
    if not token:
        return False, "请先填写 MOMO 通知机器人 Bot Token"
    if not chat_id:
        return False, "请先填写接收通知的 Chat ID（或先扫码登录 TG 自动获取）"

    proxy_url = None
    if cfg.get("proxy_enabled") and cfg.get("proxy_host"):
        ptype = (cfg.get("proxy_type") or "socks5").lower()
        proxy_url = f"{ptype}://{cfg['proxy_host'].strip()}:{int(cfg.get('proxy_port') or 7891)}"

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        async with httpx.AsyncClient(proxy=proxy_url, timeout=20.0, trust_env=False) as client:
            resp = await client.post(url, json={"chat_id": chat_id, "text": text})
            data = resp.json()
            if resp.status_code == 200 and data.get("ok"):
                return True, "通知发送成功"
            return False, f"Telegram 返回错误: {data.get('description') or resp.text[:200]}"
    except Exception as e:
        return False, f"发送通知失败: {e}"


def build_proxy(cfg: dict[str, Any]) -> tuple | None:
    if not cfg.get("proxy_enabled"):
        return None
    ptype = (cfg.get("proxy_type") or "socks5").lower()
    host = (cfg.get("proxy_host") or "").strip()
    port = int(cfg.get("proxy_port") or 7891)
    if not host:
        return None
    type_map = {
        "socks5": python_socks.ProxyType.SOCKS5,
        "socks4": python_socks.ProxyType.SOCKS4,
        "http": python_socks.ProxyType.HTTP,
    }
    return (type_map.get(ptype, python_socks.ProxyType.SOCKS5), host, port)


def make_qr_data_url(url: str) -> str:
    qr = qrcode.QRCode(border=2, box_size=8)
    qr.add_data(url)
    qr.make(fit=True)
    img = qr.make_image(fill_color="#0f172a", back_color="#ffffff")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")


def normalize_chat_ids(raw_list: list[str]) -> set[str]:
    result: set[str] = set()
    for item in raw_list:
        s = str(item).strip()
        if not s:
            continue
        result.add(s)
        digits = s.lstrip("-")
        if digits.startswith("100") and len(digits) > 10:
            result.add(digits[3:])
            result.add(f"-{digits}")
        elif digits.isdigit():
            result.add(f"-100{digits}")
            result.add(f"-{digits}")
    return result


class TelegramManager:
    def __init__(self) -> None:
        self.client: TelegramClient | None = None
        self.qr_state: str = "idle"
        self.qr_data_url: str = ""
        self.qr_error: str = ""
        self.user_info: dict[str, Any] | None = None
        self._qr_task: asyncio.Task | None = None
        self._keepalive_task: asyncio.Task | None = None
        self._handler_registered: bool = False
        self._import_lock = asyncio.Lock()

    async def init_client(self, force_reconnect: bool = False) -> TelegramClient:
        cfg = load_config()
        if self.client is not None and not force_reconnect:
            if not self.client.is_connected():
                await self.client.connect()
            return self.client

        if self.client is not None:
            try:
                await self.client.disconnect()
            except Exception:
                pass
            self.client = None
            self._handler_registered = False

        api_id = int(cfg.get("api_id") or 0)
        api_hash = (cfg.get("api_hash") or "").strip()
        if not api_id or not api_hash:
            raise RuntimeError("请先在「系统设置」中填写 Telegram API ID 和 API Hash")

        proxy = build_proxy(cfg)
        log.info("[CSV] 初始化 Telegram 客户端 (代理: %s)", f"{cfg['proxy_type']}://{cfg['proxy_host']}:{cfg['proxy_port']}" if proxy else "直连")
        client = TelegramClient(
            str(SESSION_PATH),
            api_id,
            api_hash,
            proxy=proxy,
            connection_retries=None,
            retry_delay=5,
            auto_reconnect=True,
        )
        await client.connect()
        self.client = client
        return client

    def _ensure_keepalive(self) -> None:
        if self._keepalive_task and not self._keepalive_task.done():
            return
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())

    async def _keepalive_loop(self) -> None:
        tick = 0
        while True:
            try:
                await asyncio.sleep(60)
                tick += 1
                session_file = Path(f"{SESSION_PATH}.session")
                if not session_file.exists():
                    continue
                if self.qr_state in ("waiting_scan", "need_2fa"):
                    continue

                need_reconnect = self.client is None or not self.client.is_connected()
                if not need_reconnect and tick % 5 == 0:
                    try:
                        await asyncio.wait_for(self.client.get_me(), timeout=15)
                    except Exception as e:
                        log.warning("[CSV] Telegram 心跳检测失败，准备重建连接: %s", e)
                        need_reconnect = True

                if need_reconnect:
                    log.warning("[CSV] 检测到 Telegram 连接断开，正在自动重连...")
                    try:
                        client = await self.init_client(force_reconnect=True)
                        if await client.is_user_authorized():
                            await self._on_authorized()
                            log.info("[CSV] Telegram 自动重连成功，开始补扫断线期间漏掉的 CSV...")
                            try:
                                await self.scan_recent(limit=20)
                            except Exception as se:
                                log.warning("[CSV] 重连后补扫异常: %s", se)
                        else:
                            log.warning("[CSV] Telegram 会话已失效，请重新扫码登录")
                            self.qr_state = "idle"
                    except Exception as e:
                        log.error("[CSV] Telegram 自动重连失败，60 秒后重试: %s", e)
            except asyncio.CancelledError:
                return
            except Exception as e:
                log.error("[CSV] Telegram 保活协程异常: %s", e)

    async def startup(self) -> None:
        session_file = Path(f"{SESSION_PATH}.session")
        if not session_file.exists():
            log.info("[CSV] 未检测到已登录的 Telegram 会话，请在「CSV 监控」页扫码登录")
            return
        self._ensure_keepalive()
        try:
            client = await self.init_client()
            if await client.is_user_authorized():
                await self._on_authorized()
                asyncio.create_task(self._startup_backfill())
            else:
                log.warning("[CSV] Telegram 会话已失效，请重新扫码登录")
                self.qr_state = "idle"
        except Exception as e:
            log.error("[CSV] 启动自动连接 Telegram 失败（后台保活将每 60 秒自动重试）: %s", e)
            self.qr_state = "error"
            self.qr_error = str(e)

    async def _startup_backfill(self) -> None:
        try:
            await asyncio.sleep(3)
            if self.client and self.client.is_connected() and self.qr_state == "authorized":
                await self.scan_recent(limit=20)
        except Exception as e:
            log.warning("[CSV] 启动补扫异常: %s", e)

    async def _on_authorized(self) -> None:
        assert self.client is not None
        me = await self.client.get_me()
        name = " ".join(x for x in [getattr(me, "first_name", ""), getattr(me, "last_name", "")] if x).strip()
        self.user_info = {
            "id": me.id,
            "name": name or str(me.id),
            "username": getattr(me, "username", "") or "",
            "phone": getattr(me, "phone", "") or "",
        }
        self.qr_state = "authorized"
        self.qr_data_url = ""
        self.qr_error = ""
        self._register_handler()
        self._ensure_keepalive()
        log.info("[CSV] Telegram 已登录: %s (@%s, ID: %s)，群组实时监听已就绪", self.user_info["name"], self.user_info["username"] or "-", self.user_info["id"])

    def _register_handler(self) -> None:
        if not self.client or self._handler_registered:
            return

        @self.client.on(events.NewMessage)
        async def _on_new_message(event: events.NewMessage.Event) -> None:
            try:
                await self.handle_message(event.message, source="realtime")
            except Exception as e:
                log.error("[CSV] 处理新消息异常: %s", e)

        self._handler_registered = True

    async def start_qr_login(self) -> dict[str, Any]:
        if self._qr_task and not self._qr_task.done():
            self._qr_task.cancel()
        self.qr_error = ""
        self.qr_data_url = ""

        try:
            client = await self.init_client(force_reconnect=True)
            if await client.is_user_authorized():
                await self._on_authorized()
                return self.get_status()

            qr_login = await client.qr_login()
            self.qr_data_url = make_qr_data_url(qr_login.url)
            self.qr_state = "waiting_scan"
            log.info("[CSV] 已生成 Telegram 扫码登录二维码")

            async def _wait_loop(first_qr: Any) -> None:
                current_qr = first_qr
                for attempt in range(6):
                    try:
                        await current_qr.wait(timeout=28)
                        await self._on_authorized()
                        return
                    except asyncio.TimeoutError:
                        if attempt < 5:
                            await current_qr.recreate()
                            self.qr_data_url = make_qr_data_url(current_qr.url)
                            self.qr_state = "waiting_scan"
                        else:
                            self.qr_state = "idle"
                            self.qr_data_url = ""
                            self.qr_error = "二维码已超时，请重新点击生成"
                            return
                    except SessionPasswordNeededError:
                        self.qr_state = "need_2fa"
                        self.qr_data_url = ""
                        log.info("[CSV] 扫码已确认，等待输入两步验证密码")
                        return
                    except asyncio.CancelledError:
                        return
                    except Exception as e:
                        self.qr_state = "error"
                        self.qr_error = str(e)
                        log.error("[CSV] 扫码登录异常: %s", e)
                        return

            self._qr_task = asyncio.create_task(_wait_loop(qr_login))
            return self.get_status()
        except Exception as e:
            self.qr_state = "error"
            self.qr_error = str(e)
            log.error("[CSV] 发起扫码登录失败: %s", e)
            return self.get_status()

    async def submit_2fa(self, password: str) -> dict[str, Any]:
        if not self.client:
            raise RuntimeError("客户端未连接，请重新扫码")
        try:
            await self.client.sign_in(password=password)
            await self._on_authorized()
            return self.get_status()
        except Exception as e:
            self.qr_error = f"两步验证密码错误或失败: {e}"
            log.error("[CSV] 两步验证失败: %s", e)
            raise RuntimeError(self.qr_error)

    async def logout(self) -> None:
        if self._qr_task and not self._qr_task.done():
            self._qr_task.cancel()
        if self.client:
            try:
                if await self.client.is_user_authorized():
                    await self.client.log_out()
            except Exception:
                pass
            try:
                await self.client.disconnect()
            except Exception:
                pass
            self.client = None
            self._handler_registered = False
        for suffix in ("", ".session", ".session-journal"):
            p = Path(f"{SESSION_PATH}{suffix}")
            if p.exists():
                try:
                    p.unlink()
                except OSError:
                    pass
        self.qr_state = "idle"
        self.qr_data_url = ""
        self.qr_error = ""
        self.user_info = None
        log.info("[CSV] 已退出 Telegram 登录并清除会话")

    def get_status(self) -> dict[str, Any]:
        return {
            "state": self.qr_state,
            "connected": bool(self.client and self.client.is_connected()),
            "user": self.user_info,
            "qr_data_url": self.qr_data_url,
            "error": self.qr_error,
        }

    async def list_dialogs(self) -> list[dict[str, Any]]:
        if not self.client or self.qr_state != "authorized":
            raise RuntimeError("请先扫码登录 Telegram")
        dialogs = []
        async for d in self.client.iter_dialogs(limit=150):
            if d.is_group or d.is_channel:
                dialogs.append({
                    "id": str(d.id),
                    "title": d.name or str(d.id),
                    "type": "群组" if d.is_group else "频道",
                    "username": getattr(d.entity, "username", "") or "",
                })
        return dialogs

    async def handle_message(self, message: Any, source: str = "realtime") -> bool:
        cfg = load_config()
        if not cfg.get("csv_enabled", True) and source == "realtime":
            return False
        if not message or not message.file or not message.file.name:
            return False

        chat_id = str(message.chat_id)
        watch_set = normalize_chat_ids(cfg.get("watch_chats", []))
        if watch_set and chat_id not in watch_set:
            return False

        filename = message.file.name
        pattern = (cfg.get("file_name_pattern") or r"\.csv$").strip()
        try:
            if not re.search(pattern, filename, re.IGNORECASE):
                return False
        except re.error:
            if not filename.lower().endswith(".csv"):
                return False

        sender = await message.get_sender()
        sender_id = str(getattr(sender, "id", "") or message.sender_id or "")
        sender_username = (getattr(sender, "username", "") or "").strip()
        sender_name = " ".join(
            x for x in [getattr(sender, "first_name", ""), getattr(sender, "last_name", "")] if x
        ).strip() or sender_username or sender_id

        allowed_usernames = {u.lower().lstrip("@") for u in cfg.get("sender_usernames", []) if u.strip()}
        allowed_ids = {str(i).strip() for i in cfg.get("sender_ids", []) if str(i).strip()}
        if allowed_usernames or allowed_ids:
            u_match = bool(sender_username and sender_username.lower() in allowed_usernames)
            id_match = bool(sender_id and sender_id in allowed_ids)
            if not (u_match or id_match):
                return False

        msg_key = f"{chat_id}:{message.id}"
        async with self._import_lock:
            state = load_state()
            if msg_key in state["msg_keys"]:
                return False

            log.info("[CSV] 捕获目标文件 [%s]: %s (发送人: %s @%s, %.1f KB)", source, filename, sender_name, sender_username or "-", (message.file.size or 0) / 1024)
            ensure_dirs()
            tmp_file = TMP_DIR / f"{uuid.uuid4().hex}_{filename}"
            try:
                await message.download_media(file=str(tmp_file))
                file_hash = hashlib.sha256(tmp_file.read_bytes()).hexdigest()
                if file_hash in state["file_hashes"]:
                    log.info("[CSV] 跳过内容相同的历史文件: %s", filename)
                    state["msg_keys"].append(msg_key)
                    save_state(state)
                    return False

                t0 = time.time()
                res = await import_csv_to_momo(tmp_file, filename, cfg)
                cost = round(time.time() - t0, 1)

                state["msg_keys"].append(msg_key)
                state["file_hashes"].append(file_hash)
                save_state(state)

                msg_detail = f"总计 {res['total']} · 新增 {res['imported']} · 跳过 {res['skipped']} · 更新 {res['updated']} · 错误 {res['errors']}"
                append_history("csv", {
                    "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "filename": filename,
                    "sender": f"{sender_name} (@{sender_username})" if sender_username else f"{sender_name} ({sender_id})",
                    "chat_id": chat_id,
                    "source": "实时监控" if source == "realtime" else "历史补扫",
                    "status": "success",
                    "cost": cost,
                    "message": msg_detail,
                })
                summary_line = f"导入 MOMO 成功: {filename} | {msg_detail} (耗时 {cost}s)"
                log.info("[CSV] %s", summary_line)

                ok_n, msg_n = await send_tg_notify(summary_line, cfg)
                if ok_n:
                    log.info("[CSV] 已通过 MOMO 机器人发送导入通知")
                elif cfg.get("notify_enabled") and cfg.get("notify_bot_token"):
                    log.warning("[CSV] 推送通知失败: %s", msg_n)

                if source == "realtime" and cfg.get("auto_reply_enabled", False):
                    tpl = (cfg.get("auto_reply_text") or "").strip()
                    if tpl:
                        try:
                            reply_msg = tpl.format(
                                file=filename, total=res["total"], imported=res["imported"],
                                skipped=res["skipped"], updated=res["updated"], errors=res["errors"],
                            )
                        except Exception:
                            reply_msg = tpl
                        try:
                            await message.reply(reply_msg)
                            log.info("[CSV] 已在群内自动回复原消息: %s", reply_msg)
                        except Exception as re_err:
                            log.warning("[CSV] 群内自动回复失败: %s", re_err)
                return True
            except Exception as e:
                fail_line = f"导入 MOMO 失败: {filename} | {e}"
                log.error("[CSV] %s", fail_line)
                append_history("csv", {
                    "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "filename": filename,
                    "sender": f"{sender_name} (@{sender_username})" if sender_username else f"{sender_name} ({sender_id})",
                    "chat_id": chat_id,
                    "source": "实时监控" if source == "realtime" else "历史补扫",
                    "status": "failed",
                    "message": str(e),
                })
                await send_tg_notify(fail_line, cfg)
                return False
            finally:
                if tmp_file.exists():
                    try:
                        tmp_file.unlink()
                    except OSError:
                        pass

    async def scan_recent(self, limit: int = 30) -> dict[str, Any]:
        if not self.client or self.qr_state != "authorized":
            raise RuntimeError("请先扫码登录 Telegram")
        cfg = load_config()
        chats = cfg.get("watch_chats", [])
        if not chats:
            raise RuntimeError("请先配置至少一个监控群组 ID")
        checked = 0
        imported = 0
        for cid in chats:
            try:
                target = int(cid) if str(cid).lstrip("-").isdigit() else cid
                entity = await self.client.get_entity(target)
                msgs = []
                async for m in self.client.iter_messages(entity, limit=limit, filter=InputMessagesFilterDocument):
                    msgs.append(m)
                for m in reversed(msgs):
                    checked += 1
                    if await self.handle_message(m, source="backfill"):
                        imported += 1
            except Exception as e:
                log.error("[CSV] 补扫群组 %s 失败: %s", cid, e)
        log.info("[CSV] 历史补扫完成：检查 %d 个文件，新导入 %d 个 CSV", checked, imported)
        return {"checked": checked, "imported": imported}


tg_mgr = TelegramManager()


# ======================== FastAPI App & Routes ========================


@asynccontextmanager
async def lifespan(_: FastAPI):
    ensure_dirs()
    if not CONFIG_PATH.exists():
        save_config(DEFAULT_CONFIG)
    threading.Thread(target=sorter_worker_loop, daemon=True).start()
    asyncio.create_task(tg_mgr.startup())
    yield
    if tg_mgr.client:
        try:
            await tg_mgr.client.disconnect()
        except Exception:
            pass


app = FastAPI(title="MOMO-Kit", lifespan=lifespan)


class TwoFAReq(BaseModel):
    password: str


class ScanReq(BaseModel):
    limit: int = 30


@app.get("/")
async def index():
    return FileResponse(APP_DIR / "index.html")


@app.get("/api/config")
async def api_get_config():
    return {"config": load_config(), "status": last_scan_info, "tg": tg_mgr.get_status()}


@app.post("/api/config")
async def api_save_config(payload: dict[str, Any]):
    old_cfg = load_config()
    saved = save_config(payload)
    log.info("[系统] 配置已保存 (预览模式=%s)", saved["dry_run"])
    wake_event.set()
    proxy_changed = (
        old_cfg.get("proxy_enabled") != saved.get("proxy_enabled")
        or old_cfg.get("proxy_host") != saved.get("proxy_host")
        or old_cfg.get("proxy_port") != saved.get("proxy_port")
        or old_cfg.get("api_id") != saved.get("api_id")
        or old_cfg.get("api_hash") != saved.get("api_hash")
    )
    if proxy_changed and tg_mgr.qr_state == "authorized":
        log.info("[CSV] 代理或 API 配置已变更，正在重连 Telegram...")
        asyncio.create_task(tg_mgr.startup())
    return {"ok": True, "config": saved}


@app.get("/api/logs")
async def api_logs():
    with log_lock:
        logs = list(log_buffer)
    return {"logs": logs, "status": last_scan_info, "tg": tg_mgr.get_status()}


@app.post("/api/logs/clear")
async def api_logs_clear():
    with log_lock:
        log_buffer.clear()
    return {"ok": True}


@app.get("/api/history")
async def api_history():
    return load_history()


@app.post("/api/history/clear")
async def api_history_clear(payload: dict[str, Any]):
    clear_history(payload.get("kind"))
    return {"ok": True}


@app.post("/api/sorter/scan")
async def api_sorter_scan():
    threading.Thread(target=run_sorter_once, kwargs={"force": True}, daemon=True).start()
    return {"ok": True}


@app.get("/api/browse")
async def api_browse(path: str = str(DATA_ROOT)):
    req_path = Path(path).resolve()
    root_resolved = DATA_ROOT.resolve()
    if req_path != root_resolved and root_resolved not in req_path.parents:
        req_path = root_resolved
    dirs: list[str] = []
    if req_path.exists() and req_path.is_dir():
        try:
            dirs = sorted([p.name for p in req_path.iterdir() if p.is_dir() and not p.name.startswith(".")])
        except OSError as e:
            raise HTTPException(status_code=500, detail=str(e))
    parent = str(req_path.parent) if req_path != root_resolved else str(root_resolved)
    return {"current": str(req_path), "parent": parent, "dirs": dirs}


# ---- Upgrade routes ----

@app.get("/api/upgrade/candidates")
async def api_upgrade_candidates(
    page: int = 1,
    page_size: int = 20,
    search: str = "",
    show_ignored: bool = False,
    show_done: bool = False,
):
    try:
        return await asyncio.to_thread(get_upgrade_candidates, page, page_size, search, show_ignored, show_done)
    except Exception as e:
        return JSONResponse(status_code=400, content={"ok": False, "error": str(e)})


@app.post("/api/upgrade/execute")
async def api_upgrade_execute(payload: dict[str, Any]):
    items = payload.get("items") or []
    if not items:
        return JSONResponse(status_code=400, content={"ok": False, "error": "请先勾选要洗版的影片"})
    try:
        res = await asyncio.to_thread(execute_upgrade_items, items)
        return res
    except Exception as e:
        return JSONResponse(status_code=400, content={"ok": False, "error": str(e)})


@app.post("/api/upgrade/ignore")
async def api_upgrade_ignore(payload: dict[str, Any]):
    action = payload.get("action", "add")
    code = (payload.get("code") or "").strip().upper()
    cfg = load_config()
    ignored = [c.upper() for c in cfg.get("upgrade_ignored_codes", [])]
    if action == "add" and code and code not in ignored:
        ignored.append(code)
    elif action == "remove" and code in ignored:
        ignored.remove(code)
    elif action == "clear":
        ignored = []
    save_config({"upgrade_ignored_codes": ignored})
    return {"ok": True, "ignored_codes": ignored}


@app.post("/api/upgrade/clear-done")
async def api_upgrade_clear_done():
    save_config({"upgrade_done_codes": []})
    return {"ok": True}


def sync_emby_in_momo() -> dict[str, Any]:
    cfg = load_config()
    opener, base_url = _momo_opener(cfg)
    t0 = time.time()
    log.info("[洗版] 已向 MOMO 发起 Emby 全量同步请求...")
    res = _momo_json(opener, f"{base_url}/api/emby/sync", payload={}, timeout=30)
    if not res.get("success"):
        raise RuntimeError(res.get("message") or res.get("detail") or f"触发 Emby 同步失败: {res}")

    data = res.get("data") or {}
    task_id = data.get("task_id") or res.get("task_id")
    if not task_id:
        cost = round(time.time() - t0, 1)
        log.info("[洗版] Emby 同步已完成 (耗时 %.1fs)", cost)
        return {"ok": True, "message": res.get("message") or "Emby 同步完成", "cost": cost}

    deadline = time.time() + 180
    while time.time() < deadline:
        time.sleep(1.5)
        st = _momo_json(opener, f"{base_url}/api/emby/sync/status/{task_id}", timeout=15)
        sdata = st.get("data") if isinstance(st.get("data"), dict) else st
        status = sdata.get("status", "")
        if status == "completed":
            cost = round(time.time() - t0, 1)
            r = sdata.get("result") or {}
            msg = (
                f"Emby 同步完成：共 {r.get('items', 0)} 部影片，"
                f"匹配 {r.get('codes_matched', 0)} 个番号，更新 {r.get('magnets_updated', 0)} 条磁链 (耗时 {cost}s)"
                if r else (sdata.get("message") or f"Emby 同步完成 (耗时 {cost}s)")
            )
            log.info("[洗版] %s", msg)
            return {"ok": True, "message": msg, "result": r, "cost": cost}
        if status == "failed":
            err = sdata.get("error") or sdata.get("message") or "Emby 同步失败"
            log.error("[洗版] Emby 同步失败: %s", err)
            raise RuntimeError(err)

    raise RuntimeError("等待 Emby 全量同步超时（超过 3 分钟）")


@app.post("/api/upgrade/sync-emby")
async def api_upgrade_sync_emby():
    try:
        return await asyncio.to_thread(sync_emby_in_momo)
    except Exception as e:
        return JSONResponse(status_code=400, content={"ok": False, "error": str(e)})


# ---- Subscription Folder LTX Check ----

_CODE_IGNORE_PREFIXES = {"MP", "MKV", "AVI", "WMV", "FPS", "HEVC", "AVC", "AAC", "DTS", "HDR", "SDR", "WEB", "RAW", "LTX"}
_CODE_FC2_RE = re.compile(r"\bFC2[-_ ]?(?:PPV[-_ ]?)?(\d{5,7})\b", re.IGNORECASE)
_CODE_STD_RE = re.compile(r"(?<![A-Z0-9])([A-Z]{2,6})[-_ ]?(\d{2,5})(?![0-9])", re.IGNORECASE)
_CODE_T28_RE = re.compile(r"(?<![A-Z0-9])(T28|S2M|T38|N0|K0)[-_ ]?(\d{3,5})(?![0-9])", re.IGNORECASE)


def _extract_movie_code(text: str) -> str:
    cleaned = re.sub(r"[a-zA-Z0-9.-]+\.(?:com|net|org|cc|tv|me|xyz|info)@", " ", text, flags=re.IGNORECASE)
    cleaned = re.sub(r"\b(1080p|2160p|720p|480p|60fps|30fps|h264|h265|x264|x265|4k|uhd|fhd|hd)\b", " ", cleaned, flags=re.IGNORECASE)
    m = _CODE_FC2_RE.search(cleaned)
    if m:
        return f"FC2-PPV-{m.group(1)}"
    m = _CODE_T28_RE.search(cleaned)
    if m:
        return f"{m.group(1).upper()}-{m.group(2)}"
    for m in _CODE_STD_RE.finditer(cleaned):
        prefix = m.group(1).upper()
        if prefix in _CODE_IGNORE_PREFIXES:
            continue
        return f"{prefix}-{m.group(2)}"
    return ""


def _parse_size_gb(size_str: str) -> float:
    m = re.search(r"([\d.]+)\s*(GB|MB|TB)", size_str or "", re.IGNORECASE)
    if not m:
        return 0.0
    val = float(m.group(1))
    unit = m.group(2).upper()
    if unit == "TB":
        return val * 1024.0
    if unit == "MB":
        return val / 1024.0
    return val


def scan_dir_for_ltx(scan_dir_str: str) -> dict[str, Any]:
    cfg = load_config()
    scan_dir = Path((scan_dir_str or cfg.get("subcheck_dir") or "").strip()).resolve()
    root_resolved = DATA_ROOT.resolve()
    if scan_dir != root_resolved and root_resolved not in scan_dir.parents:
        raise RuntimeError("扫描目录必须位于 /data 挂载目录内")
    if not scan_dir.exists() or not scan_dir.is_dir():
        raise RuntimeError(f"扫描目录不存在（请检查路径或 CD2 挂载）: {scan_dir}")

    video_exts = set(cfg.get("video_exts") or [".mp4", ".mkv"])
    min_bytes = int(cfg.get("min_video_mb", 100)) * 1024 * 1024

    local_movies: list[dict[str, Any]] = []
    seen_targets: set[str] = set()

    for root, _, files in os.walk(scan_dir):
        root_p = Path(root)
        for fname in sorted(files):
            fpath = root_p / fname
            if fpath.suffix.lower() not in video_exts:
                continue
            try:
                st = fpath.stat()
            except OSError:
                continue
            if st.st_size < min_bytes:
                continue
            if "LTX" in fpath.stem.upper():
                continue

            code = _extract_movie_code(fpath.stem)
            if not code and root_p != scan_dir:
                code = _extract_movie_code(root_p.name)
            if not code:
                continue

            # 确定删除目标：若在 scan_dir 的子目录内，删除紧邻 scan_dir 的那一层影片目录；否则只删视频文件本身
            if root_p == scan_dir:
                del_target = fpath
                del_is_dir = False
            else:
                rel_parts = root_p.relative_to(scan_dir).parts
                del_target = scan_dir / rel_parts[0]
                del_is_dir = True

            tkey = f"{code}:{del_target}"
            if tkey in seen_targets:
                continue
            seen_targets.add(tkey)
            local_movies.append({
                "code": code,
                "local_name": fpath.name,
                "local_size_bytes": st.st_size,
                "local_size_text": f"{st.st_size / (1024**3):.2f} GB",
                "delete_target": str(del_target),
                "delete_is_dir": del_is_dir,
                "rel_display": str(del_target.relative_to(scan_dir)),
            })

    if not local_movies:
        log.info("[查LTX] 扫描完成 %s：未发现待匹配的非 LTX 视频文件", scan_dir)
        return {
            "ok": True,
            "scan_dir": str(scan_dir),
            "scanned_count": 0,
            "matched_count": 0,
            "unmatched_count": 0,
            "matched": [],
            "unmatched_codes": [],
        }

    opener, base_url = _momo_opener(cfg)
    unique_codes = sorted({m["code"] for m in local_movies})

    def _query_code(code: str) -> tuple[str, dict[str, Any] | None]:
        candidates: list[dict[str, Any]] = []
        # 1) 查询 LTX 板块
        try:
            qs = urllib.parse.urlencode([
                ("source_site", "ltx"),
                ("q", code),
                ("page", "1"),
                ("page_size", "10"),
            ])
            res = _momo_json(opener, f"{base_url}/api/magnets?{qs}", timeout=15)
            rows = (res.get("data") or {}).get("data") or []
            for r in rows:
                if (r.get("code") or "").strip().upper() == code.upper() and (r.get("magnets") or []):
                    candidates.append(r)
        except Exception:
            pass

        # 2) 查询 1080 (agaghhh) 高清破解 (hd_cracked) 板块中的 LTX 版本
        try:
            qs2 = urllib.parse.urlencode([
                ("source_site", "agaghhh"),
                ("forum_id", "hd_cracked"),
                ("q", code),
                ("page", "1"),
                ("page_size", "10"),
            ])
            res2 = _momo_json(opener, f"{base_url}/api/magnets?{qs2}", timeout=15)
            rows2 = (res2.get("data") or {}).get("data") or []
            for r in rows2:
                if (r.get("code") or "").strip().upper() != code.upper() or not (r.get("magnets") or []):
                    continue
                title_l = (r.get("title") or "").lower()
                fn_l = _extract_ltx_filename(r.get("magnets") or []).lower()
                if "ltx" in title_l or "ltx" in fn_l:
                    candidates.append(r)
        except Exception:
            pass

        if not candidates:
            return code, None

        # 优先选择 4K/60FPS，其次按体积从大到小，同体积略优先 LTX 板块
        def _rank(r: dict[str, Any]) -> tuple[int, float, int]:
            fn = _extract_ltx_filename(r.get("magnets") or []).lower()
            title_l = (r.get("title") or "").lower()
            is_4k = 1 if ("4k" in fn or "60fps" in fn or "4k" in title_l or "60fps" in title_l) else 0
            is_ltx_site = 1 if (r.get("source_site") or "").lower() == "ltx" else 0
            return (is_4k, _parse_size_gb(r.get("size") or ""), is_ltx_site)

        best = sorted(candidates, key=_rank, reverse=True)[0]
        return code, best

    with ThreadPoolExecutor(max_workers=8) as pool:
        code_map = dict(pool.map(_query_code, unique_codes))

    matched: list[dict[str, Any]] = []
    unmatched_codes: list[str] = []
    for lm in local_movies:
        hit = code_map.get(lm["code"])
        if hit:
            magnets = hit.get("magnets") or []
            ltx_fn = _extract_ltx_filename(magnets)
            badges = [b.get("label", "") for b in (hit.get("emby_badges") or [])]
            already_ltx = bool(hit.get("in_emby") and "LTX破解" in badges)
            src_site = (hit.get("source_site") or "").lower()
            src_label = "1080·高清破解" if src_site == "agaghhh" else "LTX"
            matched.append({
                "id": hit.get("id"),
                "code": lm["code"],
                "title": hit.get("title") or lm["code"],
                "ltx_size": hit.get("size") or "",
                "source_label": src_label,
                "cover_url": hit.get("cover_url") or "",
                "magnet_url": magnets[0] if magnets else "",
                "ltx_filename": ltx_fn,
                "is_4k": "4k" in ltx_fn.lower() or "60fps" in ltx_fn.lower(),
                "already_ltx_in_emby": already_ltx,
                **lm,
            })
        else:
            if lm["code"] not in unmatched_codes:
                unmatched_codes.append(lm["code"])

    log.info("[查LTX] 扫描 %s 完成：发现 %d 部影片，其中 %d 部已出 LTX，%d 部暂未出", scan_dir, len(local_movies), len(matched), len(unmatched_codes))
    return {
        "ok": True,
        "scan_dir": str(scan_dir),
        "scanned_count": len(local_movies),
        "matched_count": len(matched),
        "unmatched_count": len(unmatched_codes),
        "matched": matched,
        "unmatched_codes": unmatched_codes,
    }


def execute_subcheck_items(items: list[dict[str, Any]], scan_dir_str: str) -> dict[str, Any]:
    cfg = load_config()
    scan_dir = Path((scan_dir_str or cfg.get("subcheck_dir") or "").strip()).resolve()
    root_resolved = DATA_ROOT.resolve()
    if scan_dir != root_resolved and root_resolved not in scan_dir.parents:
        raise RuntimeError("扫描目录不合法")

    opener, base_url = _momo_opener(cfg)
    cd2_custom_path = (cfg.get("subcheck_cd2_path") or "").strip()
    dry_run = bool(cfg.get("dry_run", False))

    results = []
    ok_count = 0
    fail_count = 0

    for it in items:
        code = (it.get("code") or "").strip()
        magnet_id = it.get("id")
        magnet_url = (it.get("magnet_url") or "").strip()
        title = (it.get("title") or code).strip()
        del_str = (it.get("delete_target") or "").strip()
        already_ltx = bool(it.get("already_ltx_in_emby", False))

        if not already_ltx and not magnet_url:
            fail_count += 1
            results.append({"code": code, "ok": False, "message": "缺少 LTX 链接"})
            continue

        try:
            if already_ltx:
                log.info("[查LTX] Emby 已有 LTX 版，跳过重复推送 CD2，仅清理旧版: %s", code)
            elif dry_run:
                log.info("[查LTX] [预览] 将推送 LTX 到 CD2: %s (%s)", code, it.get("ltx_size", ""))
            else:
                push_payload: dict[str, Any] = {
                    "magnet_url": magnet_url,
                    "title": title,
                    "tags": ["LTX破解"],
                    "magnet_id": magnet_id,
                    "allow_default_path": True,
                }
                if cd2_custom_path:
                    push_payload["custom_path"] = cd2_custom_path
                push_res = _momo_json(opener, f"{base_url}/api/downloader/push-magnet-to-clouddrive", push_payload, timeout=30)
                if not push_res.get("success"):
                    raise RuntimeError(push_res.get("message") or push_res.get("detail") or str(push_res))
                log.info("[查LTX] 已推送 LTX 到 CD2: %s", code)

            del_note = ""
            if del_str:
                del_path = Path(del_str).resolve()
                # 严格安全校验：必须严格位于 scan_dir 下，绝不允许删除 scan_dir 本身
                if del_path != scan_dir and scan_dir in del_path.parents:
                    if del_path.exists():
                        if dry_run:
                            del_note = f"[预览] 将删除旧版: {del_path.name}"
                            log.info("[查LTX] [预览] 将删除旧版: %s", del_path)
                        else:
                            if del_path.is_dir():
                                shutil.rmtree(del_path)
                            else:
                                del_path.unlink()
                            prefix = "Emby 已有 LTX，已直接删除旧版" if already_ltx else "已推送 LTX 并删除旧版"
                            del_note = f"{prefix}: {del_path.name}"
                            log.info("[查LTX] 已删除旧版: %s", del_path)
                    else:
                        del_note = f"旧文件已不存在: {del_path.name}"
                else:
                    del_note = "CD2 已推送（路径安全校验未通过，跳过删除）"
                    log.warning("[查LTX] 拒绝删除越界路径: %s", del_path)

            ok_count += 1
            append_history("subcheck", {
                "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "code": code,
                "local_size": it.get("local_size_text", ""),
                "ltx_size": it.get("ltx_size", ""),
                "status": "success",
                "message": del_note,
                "dry_run": dry_run,
            })
            results.append({"code": code, "ok": True, "message": del_note})
        except Exception as e:
            fail_count += 1
            err_msg = f"推送 CD2 失败（旧文件未删）: {e}"
            log.error("[查LTX] %s %s", code, err_msg)
            append_history("subcheck", {
                "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "code": code,
                "local_size": it.get("local_size_text", ""),
                "ltx_size": it.get("ltx_size", ""),
                "status": "failed",
                "message": err_msg,
                "dry_run": dry_run,
            })
            results.append({"code": code, "ok": False, "message": err_msg})

    return {"ok": True, "success_count": ok_count, "fail_count": fail_count, "results": results}


@app.post("/api/subcheck/scan")
async def api_subcheck_scan(payload: dict[str, Any]):
    scan_dir = (payload.get("scan_dir") or "").strip()
    try:
        return await asyncio.to_thread(scan_dir_for_ltx, scan_dir)
    except Exception as e:
        return JSONResponse(status_code=400, content={"ok": False, "error": str(e)})


@app.post("/api/subcheck/execute")
async def api_subcheck_execute(payload: dict[str, Any]):
    items = payload.get("items") or []
    scan_dir = (payload.get("scan_dir") or "").strip()
    if not items:
        return JSONResponse(status_code=400, content={"ok": False, "error": "请先勾选要处理的影片"})
    try:
        return await asyncio.to_thread(execute_subcheck_items, items, scan_dir)
    except Exception as e:
        return JSONResponse(status_code=400, content={"ok": False, "error": str(e)})


# ---- TG CSV & Notify routes ----

@app.get("/api/tg/status")
async def api_tg_status():
    return tg_mgr.get_status()


@app.post("/api/tg/qr/start")
async def api_qr_start():
    return await tg_mgr.start_qr_login()


@app.post("/api/tg/qr/2fa")
async def api_qr_2fa(req: TwoFAReq):
    try:
        return await tg_mgr.submit_2fa(req.password)
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/tg/logout")
async def api_tg_logout():
    await tg_mgr.logout()
    return {"ok": True}


@app.get("/api/tg/dialogs")
async def api_tg_dialogs():
    try:
        return {"dialogs": await tg_mgr.list_dialogs()}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/csv/scan-recent")
async def api_csv_scan_recent(req: ScanReq):
    try:
        res = await tg_mgr.scan_recent(limit=max(1, min(200, req.limit)))
        return {"ok": True, **res}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/csv/manual-import")
async def api_csv_manual_import(file: UploadFile = File(...)):
    filename = file.filename or "manual.csv"
    if not filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="请选择 .csv 文件")
    cfg = load_config()
    ensure_dirs()
    tmp_file = TMP_DIR / f"{uuid.uuid4().hex}_{filename}"
    try:
        content = await file.read()
        if not content:
            raise HTTPException(status_code=400, detail="上传的 CSV 文件为空")
        tmp_file.write_bytes(content)
        log.info("[CSV] 手动上传测试文件: %s (%.1f KB)", filename, len(content) / 1024)
        t0 = time.time()
        res = await import_csv_to_momo(tmp_file, filename, cfg)
        cost = round(time.time() - t0, 1)
        msg = f"总计 {res['total']} · 新增 {res['imported']} · 跳过 {res['skipped']} · 更新 {res['updated']} · 错误 {res['errors']}"
        append_history("csv", {
            "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "filename": filename,
            "sender": "手动上传",
            "chat_id": "-",
            "source": "手动测试",
            "status": "success",
            "cost": cost,
            "message": msg,
        })
        log.info("[CSV] 手动导入成功: %s | %s (耗时 %.1fs)", filename, msg, cost)
        return {"ok": True, "filename": filename, "message": msg, "cost": cost, **res}
    except HTTPException:
        raise
    except Exception as e:
        log.error("[CSV] 手动导入失败 (%s): %s", filename, e)
        append_history("csv", {
            "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "filename": filename,
            "sender": "手动上传",
            "chat_id": "-",
            "source": "手动测试",
            "status": "failed",
            "message": str(e),
        })
        raise HTTPException(status_code=400, detail=str(e))
    finally:
        if tmp_file.exists():
            try:
                tmp_file.unlink()
            except OSError:
                pass


@app.post("/api/csv/state/clear")
async def api_csv_state_clear():
    save_state({"msg_keys": [], "file_hashes": []})
    log.info("[CSV] 已清空去重缓存")
    return {"ok": True}


@app.post("/api/momo/test")
async def api_momo_test():
    cfg = load_config()
    try:
        client = await momo_async_client(cfg)
        await client.aclose()
        log.info("[系统] MOMO 连接与登录测试成功 (%s)", cfg["momo_url"])
        return {"ok": True, "message": "MOMO 连接与管理员登录验证成功"}
    except Exception as e:
        log.error("[系统] MOMO 连接测试失败: %s", e)
        return JSONResponse(status_code=400, content={"ok": False, "message": str(e)})


@app.post("/api/notify/test")
async def api_notify_test():
    cfg = load_config()
    ok, msg = await send_tg_notify(
        "导入 MOMO 成功（测试通知）: LTX-示例.csv | 总计 100 · 新增 10 · 跳过 90 · 更新 0 · 错误 0 (耗时 1.2s)",
        cfg,
        force=True,
    )
    if ok:
        log.info("[系统] 测试通知发送成功")
        return {"ok": True, "message": msg}
    log.warning("[系统] 测试通知发送失败: %s", msg)
    return JSONResponse(status_code=400, content={"ok": False, "message": msg})
