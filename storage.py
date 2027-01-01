"""配置与同步历史的持久化、去重键、缩略图缓存与墓碑删除语义。

文件布局（DATA_DIR 默认 <项目>/data）：
  config.json         相机地址 / 备份目录 / 持久化客户端 GUID
  synced_history.json {"version": 1, "items": {照片id: 记录}}
  thumbs/<id>.jpg     缩略图缓存（最长边 640）
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import uuid
import warnings
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from PIL import Image, ImageOps

logger = logging.getLogger("km170.storage")

APP_ROOT = Path(__file__).resolve().parent

#: Pillow 解压炸弹阈值：超过约 4000 万像素（约 7300×5500）的图片拒绝解码生成缩略图，
#: 防止恶意相机返回超大分辨率图片耗尽内存（KeyMission 170 实拍约 830 万像素，留足余量）。
#: 介于 1x~2x 阈值之间时 Pillow 只发 DecompressionBombWarning，缩略图路径会把它升级为错误。
Image.MAX_IMAGE_PIXELS = 40_000_000

DEFAULT_CONFIG: dict[str, Any] = {
    "camera_ip": "192.168.1.1",
    "camera_port": 15740,
    "backup_dir": "./backup",
    "client_guid": "",
}

WINDOWS_RESERVED = {
    "CON", "PRN", "AUX", "NUL",
    "CONIN$", "CONOUT$",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
    # Windows 同样把上标数字 ¹²³ 视作设备名的一部分（COM¹、LPT² 等）
    "COM¹", "COM²", "COM³", "LPT¹", "LPT²", "LPT³",
}

_HOST_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.\-]{0,251}[A-Za-z0-9])?$")
_GUID_RE = re.compile(r"^[0-9a-fA-F]{32}$")
_BAD_FILENAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
# 双向控制字符（RLO/LRO 等）可让文件名显示与实际相反，统一剥离
_BIDI_CONTROL_CHARS = re.compile(r"[\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069]")
_DATE_DIR_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# config.json 中最多记住的历史备份根目录数量（防止文件无限增长）
_MAX_TRUSTED_ROOTS = 64


class ConfigError(ValueError):
    """配置校验失败（消息可直接展示给用户）。"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_write_json(path: Path, data: Any) -> None:
    """同目录临时文件 + os.replace，避免写入中断留下半个 JSON。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{uuid.uuid4().hex[:8]}")
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
            fh.flush()
        os.replace(tmp, path)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def sanitize_filename(name: str, fallback: str = "photo.jpg") -> str:
    """把相机返回的文件名收敛为安全的单层文件名（防路径穿越、非法字符、Windows 保留设备名）。"""
    base = (name or "").replace("\\", "/").rsplit("/", 1)[-1].strip()
    base = _BIDI_CONTROL_CHARS.sub("", base)
    base = _BAD_FILENAME_CHARS.sub("_", base).rstrip(" .")
    if not base or base in {".", ".."}:
        base = fallback
    # Windows 设备名不区分大小写，且“COM1 .jpg”这类设备名后带空格的写法同样危险
    stem = base.split(".", 1)[0].rstrip(" ").upper()
    if stem in WINDOWS_RESERVED:
        base = "_" + base
    if len(base) > 180:
        stem_part, ext = os.path.splitext(base)
        ext = ext[:16]
        base = stem_part[: 180 - len(ext)] + ext
    return base


def cleanup_stale_part_files(backup_root: Path) -> int:
    """启动时清理上次进程崩溃/断电遗留的 .part 半成品（仅限备份根下 YYYY-MM-DD 日期目录中的 *.part）。"""
    removed = 0
    try:
        if not backup_root.is_dir():
            return 0
        for day_dir in backup_root.iterdir():
            if not day_dir.is_dir() or not _DATE_DIR_RE.match(day_dir.name):
                continue
            for part in day_dir.glob("*.part"):
                try:
                    if part.is_file():
                        part.unlink()
                        removed += 1
                except OSError:
                    pass
    except OSError:
        pass
    return removed


def unique_destination(directory: Path, filename: str) -> Path:
    """若目标已存在，追加 _1、_2… 而不覆盖已有备份。"""
    candidate = directory / filename
    if not candidate.exists():
        return candidate
    stem, suffix = os.path.splitext(filename)
    i = 1
    while True:
        candidate = directory / f"{stem}_{i}{suffix}"
        if not candidate.exists():
            return candidate
        i += 1


def _generated_thumbnail(source: Path, dest: Path, max_size: int = 640) -> tuple[int, int]:
    """用 Pillow 读取原图（按 EXIF 方向校正）、生成缩略图并返回显示宽高。"""
    with warnings.catch_warnings():
        # 超过 MAX_IMAGE_PIXELS 的图片视为解压炸弹（1x~2x 之间 Pillow 仅告警，这里升级为错误）
        warnings.simplefilter("error", Image.DecompressionBombWarning)
        with Image.open(source) as im:
            img = ImageOps.exif_transpose(im)
            if img.mode == "RGBA" or img.mode == "LA" or (img.mode == "P" and "transparency" in img.info):
                rgba = img.convert("RGBA")
                bg = Image.new("RGB", rgba.size, (255, 255, 255))
                bg.paste(rgba, mask=rgba.split()[-1])
                img = bg
            elif img.mode != "RGB":
                img = img.convert("RGB")
            width, height = img.size
            img.thumbnail((max_size, max_size), Image.Resampling.LANCZOS)
            dest.parent.mkdir(parents=True, exist_ok=True)
            tmp = dest.with_name(f"{dest.name}.tmp-{uuid.uuid4().hex[:8]}")
            try:
                img.save(tmp, "JPEG", quality=82, optimize=True, progressive=True)
                os.replace(tmp, dest)
            except BaseException:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            return width, height


def _probe_dimensions(source: Path) -> tuple[int, int] | None:
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            with Image.open(source) as im:
                rotated = ImageOps.exif_transpose(im)
                return rotated.size if rotated is not None else im.size
    except Exception:
        return None


class ConfigStore:
    """配置读写；所有修改经 asyncio.Lock 串行并原子落盘。"""

    def __init__(self, data_dir: str | Path, app_root: str | Path | None = None) -> None:
        self.data_dir = Path(data_dir)
        self.app_root = Path(app_root) if app_root is not None else APP_ROOT
        self.config_path = self.data_dir / "config.json"
        self.thumbs_dir = self.data_dir / "thumbs"
        self._lock = asyncio.Lock()
        self._config: dict[str, Any] = dict(DEFAULT_CONFIG)
        self.load()

    def load(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.thumbs_dir.mkdir(parents=True, exist_ok=True)
        loaded: dict[str, Any] = {}
        if self.config_path.exists():
            try:
                raw = json.loads(self.config_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    loaded = raw
            except Exception as exc:
                logger.warning("config.json 无法解析，将使用默认配置：%s", exc)
        cfg = dict(DEFAULT_CONFIG)
        ip = loaded.get("camera_ip")
        if isinstance(ip, str) and ip.strip():
            cfg["camera_ip"] = ip.strip()
        port = loaded.get("camera_port")
        try:
            port_int = int(port)
            if 1 <= port_int <= 65535:
                cfg["camera_port"] = port_int
        except (TypeError, ValueError):
            pass
        bdir = loaded.get("backup_dir")
        if isinstance(bdir, str) and bdir.strip():
            cfg["backup_dir"] = bdir.strip()
        guid = loaded.get("client_guid")
        if not (isinstance(guid, str) and _GUID_RE.fullmatch(guid)):
            guid = uuid.uuid4().hex
        cfg["client_guid"] = guid.lower()
        # 当前备份根目录 + 历史配置过的备份根目录：旧备份目录里的照片在切换目录后仍可读取/下载，
        # 而 synced_history.json 中被篡改指向其它位置的路径会被拒绝。
        cfg["trusted_backup_roots"] = self._merge_trusted_roots(
            loaded.get("trusted_backup_roots"),
            str(self._resolve_backup_root(cfg, self.app_root)),
        )
        self._config = cfg
        # 首次启动或补齐 GUID 时落盘，保证之后重连使用同一客户端身份
        if not self.config_path.exists() or cfg != loaded:
            try:
                atomic_write_json(self.config_path, cfg)
            except OSError as exc:
                logger.warning("保存 config.json 失败：%s", exc)

    # ---- 只读访问 -------------------------------------------------------

    def client_guid_bytes(self) -> bytes:
        return bytes.fromhex(self._config["client_guid"])

    def camera_target(self) -> tuple[str, int]:
        return str(self._config["camera_ip"]), int(self._config["camera_port"])

    @staticmethod
    def _resolve_backup_root(cfg: dict[str, Any], app_root: Path) -> Path:
        raw = str(cfg.get("backup_dir") or "").strip()
        expanded = os.path.expandvars(os.path.expanduser(raw))
        path = Path(expanded)
        if not path.is_absolute():
            path = app_root / path
        return path.resolve()

    def backup_root(self) -> Path:
        return self._resolve_backup_root(self._config, self.app_root)

    @staticmethod
    def _merge_trusted_roots(existing: Any, current_root: str) -> list[str]:
        """规范化备份根目录白名单：保留历史根目录、去重，并把当前根目录放在末尾。"""
        out: list[str] = []
        seen: set[str] = set()
        for raw in existing if isinstance(existing, list) else []:
            if not isinstance(raw, str) or not raw.strip() or "\x00" in raw:
                continue
            try:
                norm = str(Path(raw).resolve())
            except (OSError, ValueError):
                continue
            key = os.path.normcase(norm)
            if key not in seen:
                seen.add(key)
                out.append(norm)
        current = ""
        if isinstance(current_root, str) and current_root.strip():
            try:
                current = str(Path(current_root).resolve())
            except (OSError, ValueError):
                current = ""
        if current:
            key = os.path.normcase(current)
            out = [item for item in out if os.path.normcase(item) != key]
            out.append(current)
        return out[-_MAX_TRUSTED_ROOTS:]

    def trusted_backup_roots(self) -> list[str]:
        roots = self._config.get("trusted_backup_roots")
        return [str(r) for r in roots] if isinstance(roots, list) else []

    def is_within_trusted_backup_roots(self, path: str | Path) -> bool:
        """路径必须位于当前或历史备份根目录内部（且不能是根目录本身），否则拒绝读取/打包/删除。"""
        raw = str(path or "")
        if not raw.strip() or "\x00" in raw:
            return False
        try:
            resolved = Path(raw).resolve()
        except (OSError, ValueError):
            return False
        norm = os.path.normcase(str(resolved))
        for root in self.trusted_backup_roots():
            try:
                root_norm = os.path.normcase(str(Path(root).resolve()))
            except (OSError, ValueError):
                continue
            if not root_norm:
                continue
            prefix = root_norm if root_norm.endswith(os.sep) else root_norm + os.sep
            if norm.startswith(prefix):
                return True
        return False

    def public_config(self) -> dict[str, Any]:
        return {
            "camera_ip": self._config["camera_ip"],
            "camera_port": self._config["camera_port"],
            "backup_dir": self._config["backup_dir"],
            "backup_dir_resolved": str(self.backup_root()),
        }

    # ---- 校验与更新 -----------------------------------------------------

    @staticmethod
    def _validate_ip(value: str) -> str:
        ip = str(value).strip()
        if not ip:
            raise ConfigError("相机 IP 不能为空")
        if "://" in ip or any(ch.isspace() for ch in ip) or "/" in ip or "\\" in ip:
            raise ConfigError("相机 IP / 主机名格式不正确（不要包含 http:// 或路径）")
        if not _HOST_RE.match(ip):
            raise ConfigError("相机 IP / 主机名格式不正确，例如 192.168.1.1")
        return ip

    @staticmethod
    def _validate_port(value: Any) -> int:
        if isinstance(value, bool):
            raise ConfigError("端口必须是 1~65535 的整数")
        if isinstance(value, int):
            port = value
        elif isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value.strip()):
            try:
                port = int(value.strip())
            except (ValueError, OverflowError) as exc:
                raise ConfigError("端口必须是 1~65535 的整数") from exc
        else:
            raise ConfigError("端口必须是 1~65535 的整数")
        if not (1 <= port <= 65535):
            raise ConfigError("端口必须在 1~65535 之间")
        return port

    @staticmethod
    def _is_protected_dir(resolved: Path) -> bool:
        """拒绝磁盘/文件系统根目录以及 Windows、Program Files 等系统目录。"""
        if resolved.parent == resolved:
            return True  # 盘符根（如 E:\）或 /
        norm = os.path.normcase(str(resolved))
        for var in ("SystemRoot", "WINDIR", "ProgramFiles", "ProgramFiles(x86)", "ProgramData"):
            val = os.environ.get(var)
            if not val:
                continue
            try:
                root = os.path.normcase(str(Path(val).resolve()))
            except (OSError, ValueError):
                continue
            if norm == root or norm.startswith(root + os.sep):
                return True
        return False

    def _validate_backup_dir(self, value: str) -> str:
        raw = str(value).strip()
        if not raw:
            raise ConfigError("本地备份目录不能为空")
        if "\x00" in raw:
            raise ConfigError("本地备份目录包含非法字符")
        expanded = os.path.expandvars(os.path.expanduser(raw))
        path = Path(expanded)
        if not path.is_absolute():
            path = self.app_root / path
        try:
            resolved = path.resolve()
        except (OSError, ValueError) as exc:
            raise ConfigError(f"本地备份路径不合法：{exc}") from exc
        if self._is_protected_dir(resolved):
            raise ConfigError("备份目录不能使用磁盘根目录或系统目录，请选择专门的子文件夹")
        try:
            path.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ConfigError(f"无法创建备份目录：{exc}") from exc
        if not path.is_dir():
            raise ConfigError("本地备份路径不是文件夹")
        probe = path / f".km170_write_test_{uuid.uuid4().hex[:8]}.tmp"
        try:
            probe.write_bytes(b"ok")
        except OSError as exc:
            raise ConfigError(f"备份目录不可写：{exc}") from exc
        finally:
            try:
                probe.unlink(missing_ok=True)
            except OSError:
                pass
        return raw

    async def update(
        self,
        camera_ip: str | None = None,
        camera_port: int | None = None,
        backup_dir: str | None = None,
    ) -> dict[str, Any]:
        async with self._lock:
            new_cfg = dict(self._config)
            if camera_ip is not None:
                new_cfg["camera_ip"] = self._validate_ip(camera_ip)
            if camera_port is not None:
                new_cfg["camera_port"] = self._validate_port(camera_port)
            if backup_dir is not None:
                new_cfg["backup_dir"] = await asyncio.to_thread(self._validate_backup_dir, backup_dir)
                old_root = str(self.backup_root())
                new_root = str(self._resolve_backup_root(new_cfg, self.app_root))
                merged = self._merge_trusted_roots(self.trusted_backup_roots(), old_root)
                new_cfg["trusted_backup_roots"] = self._merge_trusted_roots(merged, new_root)
            await asyncio.to_thread(atomic_write_json, self.config_path, new_cfg)
            self._config = new_cfg
        return self.public_config()


class HistoryStore:
    """同步历史：去重键、公开照片对象、缩略图、删除与墓碑记录。"""

    def __init__(self, config_store: ConfigStore) -> None:
        self.config = config_store
        self.history_path = config_store.data_dir / "synced_history.json"
        self.thumbs_dir = config_store.thumbs_dir
        self._lock = asyncio.Lock()
        self._items: dict[str, dict[str, Any]] = {}
        self.load()

    def load(self) -> None:
        self.thumbs_dir.mkdir(parents=True, exist_ok=True)
        if not self.history_path.exists():
            self._items = {}
            return
        try:
            raw = json.loads(self.history_path.read_text(encoding="utf-8"))
            items = raw.get("items", {}) if isinstance(raw, dict) else {}
            if not isinstance(items, dict):
                raise ValueError("items 字段不是对象")
            cleaned: dict[str, dict[str, Any]] = {}
            for key, rec in items.items():
                if isinstance(rec, dict) and isinstance(rec.get("id"), str):
                    cleaned[key] = rec
            self._items = cleaned
        except Exception as exc:
            logger.error("synced_history.json 无法解析，已备份为 .corrupt 并使用空历史：%s", exc)
            try:
                backup = self.history_path.with_name(
                    f"synced_history.corrupt-{datetime.now().strftime('%Y%m%d%H%M%S')}.json"
                )
                os.replace(self.history_path, backup)
            except OSError:
                pass
            self._items = {}

    # ---- 去重与查询 -----------------------------------------------------

    @staticmethod
    def make_id(filename: str, size: int, capture_raw: str | None) -> str:
        payload = f"{(filename or '').lower()}|{int(size)}|{(capture_raw or '').strip()}"
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]

    def has(self, photo_id: str) -> bool:
        return photo_id in self._items

    def get(self, photo_id: str) -> dict[str, Any] | None:
        rec = self._items.get(photo_id)
        return dict(rec) if rec is not None else None

    def all_items(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self._items.values()]

    @staticmethod
    def _is_safe_thumb_name(thumb: Any) -> bool:
        """缩略图名必须是 thumbs_dir 下的纯文件名，拒绝路径分隔符/盘符/空字节。"""
        if not isinstance(thumb, str) or not thumb or "\x00" in thumb:
            return False
        if thumb in (".", "..") or any(sep in thumb for sep in ("/", "\\", ":")):
            return False
        return Path(thumb).name == thumb

    def public_photo(self, record: dict[str, Any]) -> dict[str, Any]:
        pid = record["id"]
        thumb = record.get("thumb")
        has_thumb = (
            bool(thumb)
            and self._is_safe_thumb_name(thumb)
            and (self.thumbs_dir / thumb).is_file()
        )
        return {
            "id": pid,
            "filename": record.get("filename", ""),
            "capture_time": record.get("capture_time", ""),
            "size": int(record.get("size") or 0),
            "width": int(record.get("width") or 0),
            "height": int(record.get("height") or 0),
            "backup_path": record.get("backup_path", ""),
            "source": record.get("source", "history"),
            "added_at": record.get("added_at", ""),
            "has_thumb": has_thumb,
            "thumb_url": f"/api/photos/{pid}/thumb",
            "preview_url": f"/api/photos/{pid}/file",
            "download_url": f"/api/photos/{pid}/download",
        }

    def list_active_public(self) -> list[dict[str, Any]]:
        active = [r for r in self._items.values() if r.get("status") == "active"]
        active.sort(key=lambda r: (str(r.get("capture_time") or ""), str(r.get("added_at") or "")), reverse=True)
        return [self.public_photo(r) for r in active]

    # ---- 写入 -----------------------------------------------------------

    async def _save_locked(self) -> None:
        payload = {"version": 1, "items": self._items}
        fut = asyncio.ensure_future(asyncio.to_thread(atomic_write_json, self.history_path, payload))
        cancelled = False
        while not fut.done():
            try:
                await asyncio.shield(fut)
            except asyncio.CancelledError:
                cancelled = True
        if cancelled:
            # 线程无法被取消：取消时也必须等它真正结束，否则旧快照可能在释放锁后覆盖新写入。
            # 写入成功才恢复上抛 CancelledError；写入失败则抛出真实异常，交由调用方回滚。
            fut.result()
            raise asyncio.CancelledError()
        fut.result()

    async def add(self, record: dict[str, Any]) -> None:
        async with self._lock:
            self._items[record["id"]] = record
            try:
                await self._save_locked()
            except asyncio.CancelledError:
                # 能走到这里说明写入已成功落盘：保留内存记录与磁盘一致，仅继续上抛取消
                raise
            except BaseException:
                # 落盘失败则回滚内存，避免出现“看似已保存、重启后消失”
                self._items.pop(record["id"], None)
                raise

    async def generate_thumbnail(
        self, source_path: Path, photo_id: str
    ) -> tuple[str | None, int | None, int | None]:
        """后台线程生成缩略图；返回 (缩略图文件名或 None, 显示宽, 显示高)。"""
        dest = self.thumbs_dir / f"{photo_id}.jpg"
        try:
            w, h = await asyncio.to_thread(_generated_thumbnail, Path(source_path), dest)
            return dest.name, w, h
        except Exception as exc:
            logger.warning("生成缩略图失败（%s）：%s", source_path, exc)
            try:
                dims = await asyncio.to_thread(_probe_dimensions, Path(source_path))
            except OSError as probe_exc:
                logger.warning("读取原图尺寸失败（%s）：%s", source_path, probe_exc)
                return None, None, None
            if dims:
                return None, dims[0], dims[1]
            return None, None, None

    # ---- 删除（墓碑） ---------------------------------------------------

    async def remove_photos(self, ids: list[str] | None, delete_backup: bool) -> dict[str, Any]:
        """移除 active 照片。ids=None 表示全部 active；返回统计信息。

        墓碑语义：记录保留在 synced_history.json（status=cache_removed/deleted），
        因此下次重连枚举到同一张相机照片时会被去重跳过，不会自动重新下载。
        事务顺序：先把墓碑落盘再删文件；落盘失败时内存回滚、不删任何文件。
        """
        async with self._lock:
            if ids is None:
                targets = [r for r in self._items.values() if r.get("status") == "active"]
            else:
                wanted = list(dict.fromkeys(ids))
                targets = []
                for pid in wanted:
                    rec = self._items.get(pid)
                    if rec is not None and rec.get("status") == "active":
                        targets.append(rec)

            removed: list[str] = []
            failed: list[dict[str, str]] = []
            backups_deleted = 0
            backups_missing = 0
            kept_backups = 0
            reverted: list[str] = []
            now = utc_now_iso()

            # 阶段一：仅检查并判定（所有 await 在此完成），暂存待删原图
            to_delete: dict[str, Path] = {}
            picked: list[dict[str, Any]] = []
            for rec in targets:
                pid = rec["id"]
                raw_backup = str(rec.get("backup_path") or "").strip()
                backup_path = Path(raw_backup) if raw_backup else None
                # 只信任当前/历史备份根目录内部的路径：被篡改的历史记录指向外部文件时绝不删除
                backup_allowed = bool(backup_path) and self.config.is_within_trusted_backup_roots(backup_path)

                if delete_backup:
                    if not raw_backup:
                        backups_missing += 1
                    elif backup_path is None or not backup_allowed:
                        logger.warning("拒绝删除不在备份目录内的原图路径：%s", raw_backup)
                        backups_missing += 1
                    else:
                        try:
                            exists = await asyncio.to_thread(backup_path.exists)
                        except OSError as exc:
                            logger.error("检查备份原图失败（%s）：%s", backup_path, exc)
                            failed.append({"id": pid, "error": f"无法删除备份原图：{exc}"})
                            continue
                        if exists:
                            to_delete[pid] = backup_path
                        else:
                            backups_missing += 1
                elif backup_path is not None and backup_allowed:
                    try:
                        if await asyncio.to_thread(backup_path.is_file):
                            kept_backups += 1
                    except OSError:
                        pass
                picked.append(rec)

            # 先写墓碑再删文件：落盘成功前不改动任何记录，避免“原图已删但记录仍 active”
            changed: list[tuple[dict[str, Any], dict[str, Any]]] = []
            for rec in picked:
                prev = {
                    "status": rec.get("status"),
                    "has_changed_at": "status_changed_at" in rec,
                    "changed_at": rec.get("status_changed_at"),
                }
                rec["status"] = "deleted" if delete_backup else "cache_removed"
                rec["status_changed_at"] = now
                changed.append((rec, prev))

            if changed:
                try:
                    await self._save_locked()
                except asyncio.CancelledError:
                    # 写入已成功落盘：墓碑与磁盘一致，保持墓碑状态且不删除任何文件
                    raise
                except BaseException:
                    for rec, prev in changed:
                        rec["status"] = prev["status"]
                        if prev["has_changed_at"]:
                            rec["status_changed_at"] = prev["changed_at"]
                        else:
                            rec.pop("status_changed_at", None)
                    raise

            # 阶段二：墓碑已落盘，再删除原图与缩略图
            for rec, prev in changed:
                pid = rec["id"]
                backup_path = to_delete.get(pid)
                if backup_path is not None:
                    try:
                        await asyncio.to_thread(backup_path.unlink)
                        backups_deleted += 1
                    except FileNotFoundError:
                        backups_missing += 1
                    except OSError as exc:
                        # 删除原图失败：恢复为 active 并二次落盘，避免“列表消失但原图还在”的假删除
                        logger.error("删除备份原图失败（%s）：%s", backup_path, exc)
                        failed.append({"id": pid, "error": f"无法删除备份原图：{exc}"})
                        rec["status"] = "active"
                        if prev["has_changed_at"]:
                            rec["status_changed_at"] = prev["changed_at"]
                        else:
                            rec.pop("status_changed_at", None)
                        reverted.append(pid)
                        continue

                thumb = rec.get("thumb")
                if self._is_safe_thumb_name(thumb):
                    try:
                        await asyncio.to_thread((self.thumbs_dir / thumb).unlink, True)
                    except OSError as exc:
                        logger.warning("删除缩略图失败（%s）：%s", thumb, exc)

                removed.append(pid)

            if reverted:
                try:
                    await self._save_locked()
                except OSError as exc:
                    logger.error("保存原图删除失败后的恢复结果失败：%s", exc)

            return {
                "removed": removed,
                "backups_deleted": backups_deleted,
                "backups_missing": backups_missing,
                "kept_backups": kept_backups,
                "failed": failed,
            }
