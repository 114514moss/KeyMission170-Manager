"""KeyMission 170 本地网页管理器 —— FastAPI 入口。

职责：
  * 组装 ConfigStore / HistoryStore / CameraService；
  * 提供 REST API（配置、照片列表、缩略图/原图/下载、流式 ZIP、删除）与 WebSocket /ws；
  * 托管单文件前端 static/index.html；
  * 直接 `python main.py` 运行时启动 uvicorn，并按需延迟打开默认浏览器。

安全约定：
  * 仅监听本机 127.0.0.1；所有 HTTP 请求校验 Host，写请求与 WebSocket 校验 Origin/Referer（防 DNS rebinding 与跨站请求）；
  * 照片相关接口只接受 history 记录里的 id；文件路径只取记录中的 backup_path 与缩略图字段，
    且 backup_path 必须位于当前或历史备份根目录内部，不接受任何来自客户端的文件路径参数。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import threading
import time
import urllib.request
import webbrowser
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import uvicorn
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel
from starlette.exceptions import HTTPException as StarletteHTTPException

from camera_service import CameraService
from storage import ConfigError, ConfigStore, HistoryStore
from zip_stream import stream_zip

# 仅当 root logger 尚无 handler 时生效（pytest 等已有日志配置的场景不会被覆盖）
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("km170.main")

APP_ROOT = Path(__file__).resolve().parent
STATIC_INDEX = APP_ROOT / "static" / "index.html"

# 非 ZIP64 上限：ZIP 内文件数据总大小必须严格小于 0xFFFFFFFF，条目数不超过 65535
ZIP_MAX_TOTAL_BYTES = 0xFFFFFFFF
ZIP_MAX_ENTRIES = 65535
_DATE_DIR_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
# FastAPI/Starlette 内置异常（如路由不存在 404、方法不允许 405）的英文 detail 兜底翻译
_HTTP_STATUS_ZH = {
    400: "请求参数不正确",
    403: "禁止访问该资源",
    404: "请求的资源不存在",
    405: "请求方法不被允许",
    409: "请求与当前状态冲突",
    413: "请求体过大",
    415: "不支持的请求内容类型",
    503: "服务暂时不可用",
}

# ---------------------------------------------------------------------------
# 本机访问安全策略
# ---------------------------------------------------------------------------

#: 允许的 Host / Origin 主机名：服务只监听 127.0.0.1，只接受本机回环地址访问。
#: 校验 Host 可阻止 DNS rebinding（攻击者域名解析到 127.0.0.1 后以同源身份读取接口）。
ALLOWED_LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
#: 需要校验 Origin/Referer 的写操作方法（浏览器的跨站写请求即使无预检也会带 Origin）
_STATE_CHANGING_METHODS = frozenset({"POST", "PUT", "DELETE", "PATCH"})
#: 请求体上限：本应用所有接口只接收很小的 JSON，1 MiB 足够且防止跨站大请求耗尽内存
MAX_REQUEST_BODY_BYTES = 1024 * 1024

#: 所有 HTTP 响应统一附带的安全响应头
SECURITY_HEADERS: dict[str, str] = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": (
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline'; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data: blob:; "
        "font-src 'self' data:; "
        "connect-src 'self' ws://127.0.0.1:* ws://localhost:*; "
        "object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
    ),
}

#: /file 内联预览只允许真正的图片扩展名；其它扩展名一律按二进制附件下载，
#: 绝不以 text/html、image/svg+xml 等可执行内容的类型内联回放（防御被攻陷相机返回的伪装文件）。
_IMAGE_MEDIA_TYPES: dict[str, str] = {
    ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".jpe": "image/jpeg", ".jfif": "image/jpeg",
    ".png": "image/png", ".gif": "image/gif", ".bmp": "image/bmp",
    ".tif": "image/tiff", ".tiff": "image/tiff",
    ".jp2": "image/jp2", ".jpx": "image/jp2", ".jpf": "image/jp2", ".j2k": "image/jp2",
    ".webp": "image/webp",
}


class _BodyTooLarge(Exception):
    """分块传输的请求体超过 MAX_REQUEST_BODY_BYTES。"""


def _safe_image_media_type(path: Path) -> str:
    return _IMAGE_MEDIA_TYPES.get(path.suffix.lower(), "application/octet-stream")


class _SafeFileResponse(FileResponse):
    """发送文件失败兜底：响应尚未开始时文件缺失改为 404 JSON，已开始发送则只记录不重发。"""

    def __init__(self, *args: Any, missing_detail: str = "备份原图文件已丢失", **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._missing_detail = missing_detail

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        response_started = False

        async def guarded_send(message: dict[str, Any]) -> None:
            nonlocal response_started
            if message.get("type") == "http.response.start":
                response_started = True
            await send(message)

        try:
            await super().__call__(scope, receive, guarded_send)
        except Exception as exc:
            if response_started:
                # 响应已发出部分字节，无法再改状态码，也不能二次发送
                logger.warning("发送文件 %s 中断：%s", self.path, exc)
                return
            if not self._is_missing_failure(exc):
                raise
            logger.warning("发送文件 %s 时文件已丢失（可能被并发删除）：%s", self.path, exc)
            await JSONResponse({"detail": self._missing_detail}, status_code=404)(scope, receive, send)

    def _is_missing_failure(self, exc: Exception) -> bool:
        if isinstance(exc, (FileNotFoundError, IsADirectoryError, NotADirectoryError)):
            return True
        # FileResponse 在 os.stat 分支对缺失文件抛 RuntimeError，打开文件也可能抛 OSError；结合路径现状确认
        if isinstance(exc, (RuntimeError, OSError)):
            return not Path(self.path).is_file()
        return False


def _split_host_port(value: str) -> tuple[str, int | None] | None:
    """把 Host 头解析为 (hostname, port)；格式非法返回 None。"""
    value = (value or "").strip().lower()
    if not value or any(ch in value for ch in " \t\r\n/@\\"):
        return None
    if value.startswith("["):
        end = value.find("]")
        if end < 0:
            return None
        host = value[1:end]
        rest = value[end + 1:]
        if not rest:
            port_s = ""
        elif rest.startswith(":"):
            port_s = rest[1:]
        else:
            return None
    else:
        if value.count(":") > 1:
            return None
        if ":" in value:
            host, port_s = value.rsplit(":", 1)
        else:
            host, port_s = value, ""
    if not host:
        return None
    port: int | None = None
    if port_s != "":
        if not port_s.isdigit() or len(port_s) > 5:
            return None
        port = int(port_s)
        if not 1 <= port <= 65535:
            return None
    return host, port


def _host_header_allowed(host_header: str) -> bool:
    parsed = _split_host_port(host_header)
    return parsed is not None and parsed[0] in ALLOWED_LOCAL_HOSTS


def _origin_matches_host(origin: str, host_header: str, scheme: str) -> bool:
    """Origin（或 Referer）必须是本地主机，且与请求 Host 同协议、同主机、同端口。"""
    try:
        parsed = urlsplit((origin or "").strip())
    except ValueError:
        return False
    if parsed.scheme != scheme or not parsed.hostname:
        return False
    origin_host = parsed.hostname.lower()
    if origin_host not in ALLOWED_LOCAL_HOSTS:
        return False
    host = _split_host_port(host_header)
    if host is None:
        return False
    h_host, h_port = host
    try:
        o_port = parsed.port
    except ValueError:
        return False
    default_port = 443 if scheme == "https" else 80
    return origin_host == h_host and (h_port or default_port) == (o_port or default_port)


async def _send_json_response(send: Any, status: int, detail: str) -> None:
    """中间件直接返回 JSON 错误（带安全响应头）。"""
    body = json.dumps({"detail": detail}, ensure_ascii=False).encode("utf-8")
    headers = [
        (b"content-type", b"application/json; charset=utf-8"),
        (b"content-length", str(len(body)).encode("latin-1")),
    ]
    for name, value in SECURITY_HEADERS.items():
        headers.append((name.lower().encode("latin-1"), value.encode("latin-1")))
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


class SecurityMiddleware:
    """纯 ASGI 中间件：Host 校验、跨站写请求拦截、请求体上限、安全响应头。"""

    def __init__(self, app: Any, max_body_bytes: int = MAX_REQUEST_BODY_BYTES) -> None:
        self.app = app
        self.max_body_bytes = int(max_body_bytes)

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        scope_type = scope.get("type")
        headers = {k.lower(): v for k, v in (scope.get("headers") or [])}

        if scope_type == "websocket":
            host = headers.get(b"host", b"").decode("latin-1")
            scheme = "https" if scope.get("scheme") == "wss" else "http"
            origin = headers.get(b"origin")
            allowed = _host_header_allowed(host) and (
                origin is None or _origin_matches_host(origin.decode("latin-1"), host, scheme)
            )
            if not allowed:
                # 未 accept 直接 close：Starlette 会以 HTTP 403 拒绝握手
                await send({"type": "websocket.close", "code": 1008})
                return
            await self.app(scope, receive, send)
            return

        if scope_type != "http":
            await self.app(scope, receive, send)
            return

        host = headers.get(b"host", b"").decode("latin-1")
        scheme = "https" if scope.get("scheme") == "https" else "http"
        if not _host_header_allowed(host):
            await _send_json_response(send, 400, "仅允许通过 localhost 或 127.0.0.1 访问本服务")
            return

        method = str(scope.get("method", "GET")).upper()
        if method in _STATE_CHANGING_METHODS:
            origin = headers.get(b"origin")
            referer = headers.get(b"referer")
            if origin is not None:
                same_origin = _origin_matches_host(origin.decode("latin-1"), host, scheme)
            elif referer is not None:
                same_origin = _origin_matches_host(referer.decode("latin-1"), host, scheme)
            else:
                same_origin = True  # 非浏览器客户端（命令行/测试）不带 Origin/Referer
            if not same_origin:
                await _send_json_response(send, 403, "禁止跨站访问该接口")
                return

        content_length = headers.get(b"content-length")
        if content_length is not None:
            try:
                declared = int(content_length.strip() or b"0")
            except ValueError:
                declared = -1
            if declared < 0:
                await _send_json_response(send, 400, "请求头 Content-Length 不合法")
                return
            if declared > self.max_body_bytes:
                await _send_json_response(send, 413, "请求体过大")
                return

        received_total = 0
        body_too_large = False

        async def limited_receive() -> dict[str, Any]:
            nonlocal received_total, body_too_large
            message = await receive()
            if message.get("type") == "http.request":
                received_total += len(message.get("body") or b"")
                if received_total > self.max_body_bytes:
                    body_too_large = True
                    raise _BodyTooLarge()
            return message

        too_large_body = json.dumps({"detail": "请求体过大"}, ensure_ascii=False).encode("utf-8")
        too_large_sent = False

        async def send_with_headers(message: dict[str, Any]) -> None:
            if body_too_large:
                # FastAPI 会把读取请求体时的异常转成 400；这里统一改写为 413 + 中文提示
                nonlocal too_large_sent
                if message.get("type") == "http.response.start":
                    headers = [
                        (b"content-type", b"application/json; charset=utf-8"),
                        (b"content-length", str(len(too_large_body)).encode("latin-1")),
                    ]
                    for name, value in SECURITY_HEADERS.items():
                        headers.append((name.lower().encode("latin-1"), value.encode("latin-1")))
                    await send({"type": "http.response.start", "status": 413, "headers": headers})
                elif message.get("type") == "http.response.body" and not too_large_sent:
                    too_large_sent = True
                    await send({"type": "http.response.body", "body": too_large_body, "more_body": False})
                return
            if message.get("type") == "http.response.start":
                raw_headers = list(message.get("headers") or [])
                present = {key.lower() for key, _ in raw_headers}
                for name, value in SECURITY_HEADERS.items():
                    encoded = name.lower().encode("latin-1")
                    if encoded not in present:
                        raw_headers.append((encoded, value.encode("latin-1")))
                message = {**message, "headers": raw_headers}
            await send(message)

        await self.app(scope, limited_receive, send_with_headers)


# ---------------------------------------------------------------------------
# 请求体模型
# ---------------------------------------------------------------------------


class ConfigUpdate(BaseModel):
    """PUT /api/config 请求体；字段全部可选，具体校验交给 ConfigStore.update（中文错误）。"""

    camera_ip: str | None = None
    # 故意放宽为 Any：bool/小数/字符串/越界整数等一律交给 ConfigStore 统一给出中文校验信息
    camera_port: Any = None
    backup_dir: str | None = None


class ZipRequest(BaseModel):
    ids: list[str] | None = None


class DeleteRequest(BaseModel):
    ids: list[str] | None = None  # None = 全部 active 照片；[] = 不移除任何照片
    delete_backup: bool = False


# ---------------------------------------------------------------------------
# 纯函数辅助
# ---------------------------------------------------------------------------


def _validation_detail(exc: RequestValidationError) -> str:
    """把 FastAPI/Pydantic 默认的英文校验错误转成简短中文提示。"""
    errors = exc.errors() if hasattr(exc, "errors") else []
    if not errors:
        return "请求参数格式不正确"
    first = errors[0] or {}
    if first.get("type") == "json_invalid":
        return "请求体不是合法的 JSON 格式"
    loc = [str(part) for part in (first.get("loc") or ()) if part not in ("body", "query", "path")]
    if loc:
        return f"请求参数格式不正确：字段 {' / '.join(loc)} 无效"
    return "请求参数格式不正确（请求体应为 JSON 对象）"


def _record_backup_path(config_store: ConfigStore, record: dict[str, Any]) -> Path | None:
    """取 history 记录中的备份原图路径；必须位于当前/历史备份根目录内，否则视为不可用。"""
    raw = str(record.get("backup_path") or "").strip()
    if not raw or "\x00" in raw:
        return None
    path = Path(raw)
    # 防御被篡改的 synced_history.json：指向备份目录外的路径不得用于读取、打包或删除
    if not config_store.is_within_trusted_backup_roots(path):
        return None
    return path


def _record_thumb_path(thumbs_dir: Path, record: dict[str, Any]) -> Path | None:
    """取缩略图文件；只接受 thumbs 目录下的单层文件名，防御被篡改的历史记录。"""
    thumb = record.get("thumb")
    if not isinstance(thumb, str) or not thumb.strip():
        return None
    if Path(thumb).name != thumb or "/" in thumb or "\\" in thumb or ".." in thumb:
        return None
    return thumbs_dir / thumb


def _date_folder(record: dict[str, Any]) -> str:
    """ZIP 内日期目录（YYYY-MM-DD）；拍摄时间非法时退回入库日期或“未分类”。"""
    for key in ("capture_time", "added_at"):
        day = str(record.get(key) or "")[:10]
        if _DATE_DIR_RE.match(day):
            return day
    return "未分类"


def _unique_arcname(folder: str, filename: str, used: set[str]) -> str:
    """ZIP 内路径 YYYY-MM-DD/<文件名>；重名时依次追加 _1、_2…（大小写不敏感去重）。"""
    stem, ext = os.path.splitext(filename)
    candidate = f"{folder}/{filename}"
    index = 1
    while candidate.lower() in used:
        candidate = f"{folder}/{stem}_{index}{ext}"
        index += 1
    used.add(candidate.lower())
    return candidate


# ---------------------------------------------------------------------------
# 应用工厂
# ---------------------------------------------------------------------------


def create_app(data_dir: str | Path | None = None) -> FastAPI:
    """构建 FastAPI 应用；data_dir 为空时使用 KM170_DATA_DIR 或 <项目>/data。"""
    if data_dir is not None:
        data_path = Path(data_dir).resolve()
    else:
        env_dir = os.environ.get("KM170_DATA_DIR")
        data_path = Path(env_dir).resolve() if env_dir else (APP_ROOT / "data").resolve()

    config_store = ConfigStore(data_path)
    history = HistoryStore(config_store)
    service = CameraService(config_store, history)
    # 串行化整个“读旧值→更新→比较→记日志/重连”流程，避免并发 PUT 都拿旧值作 before 而重复记日志、重复重连
    config_update_lock = asyncio.Lock()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await service.start()
        try:
            yield
        finally:
            await service.stop()

    application = FastAPI(
        title="KeyMission 170 Manager",
        version="1.0.0",
        description="Nikon KeyMission 170 本地网页管理器（相机备份、照片墙、打包下载）",
        lifespan=lifespan,
        # 不暴露交互式文档 / OpenAPI（减少本机服务的可探测面与外链请求）
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    # 挂到 app.state 供测试直接访问内部存储/服务
    application.state.config_store = config_store
    application.state.history = history
    application.state.service = service

    # 安全中间件：Host/Origin 校验、请求体上限、安全响应头
    application.add_middleware(SecurityMiddleware)

    # ---- 异常处理：保证客户端拿到的 detail 始终是中文可读文本 ----------------

    @application.exception_handler(StarletteHTTPException)
    async def _handle_http_exception(_request: Request, exc: StarletteHTTPException) -> JSONResponse:
        detail = exc.detail
        if not isinstance(detail, str) or not _CJK_RE.search(detail):
            detail = _HTTP_STATUS_ZH.get(exc.status_code) or f"请求失败（HTTP {exc.status_code}）"
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": detail},
            headers=getattr(exc, "headers", None),
        )

    @application.exception_handler(RequestValidationError)
    async def _handle_validation_error(_request: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(status_code=422, content={"detail": _validation_detail(exc)})

    @application.exception_handler(_BodyTooLarge)
    async def _handle_body_too_large(_request: Request, _exc: _BodyTooLarge) -> JSONResponse:
        return JSONResponse(status_code=413, content={"detail": "请求体过大"})

    @application.exception_handler(Exception)
    async def _handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("处理请求 %s %s 时发生未预期错误：%s", request.method, request.url.path, exc)
        return JSONResponse(status_code=500, content={"detail": "服务器内部错误，请稍后重试"})

    # ---- 页面与基础探活 -----------------------------------------------------

    @application.get("/", include_in_schema=False)
    async def index_page() -> Response:
        if not STATIC_INDEX.is_file():
            raise HTTPException(status_code=404, detail="前端页面文件 static/index.html 不存在")
        return FileResponse(
            STATIC_INDEX,
            media_type="text/html; charset=utf-8",
            headers={"Cache-Control": "no-cache"},
        )

    @application.get("/favicon.ico", include_in_schema=False)
    async def favicon() -> Response:
        return Response(status_code=204)

    @application.get("/api/health")
    async def api_health() -> dict[str, bool]:
        return {"ok": True}

    @application.get("/api/state")
    async def api_state() -> dict[str, Any]:
        return service.get_snapshot()

    # ---- 配置 ---------------------------------------------------------------

    @application.get("/api/config")
    async def api_get_config() -> dict[str, Any]:
        return config_store.public_config()

    @application.put("/api/config")
    async def api_put_config(payload: ConfigUpdate) -> dict[str, Any]:
        async with config_update_lock:
            before = config_store.public_config()
            try:
                updated = await config_store.update(
                    camera_ip=payload.camera_ip,
                    camera_port=payload.camera_port,
                    backup_dir=payload.backup_dir,
                )
            except (ConfigError, ValueError) as exc:
                raise HTTPException(status_code=400, detail=str(exc) or "配置校验失败") from exc
            except OSError as exc:
                raise HTTPException(status_code=400, detail=f"保存配置失败：{exc}") from exc

            # 先广播最新公开配置，再按变化内容记日志/重连
            await service.publish_config()

            camera_changed = (
                updated.get("camera_ip") != before.get("camera_ip")
                or int(updated.get("camera_port") or 0) != int(before.get("camera_port") or 0)
            )
            backup_changed = updated.get("backup_dir_resolved") != before.get("backup_dir_resolved")
            if camera_changed:
                service.add_log(
                    "info",
                    f"相机地址已更新为 {updated['camera_ip']}:{updated['camera_port']}，正在重新连接",
                )
            if backup_changed:
                service.add_log("info", f"本地备份目录已更新：{updated['backup_dir_resolved']}")
            if camera_changed:
                # 仅相机地址变化才需要重连；只改备份目录时对新下载生效，不影响当前连接
                await service.restart("配置已更新")
            return updated

    @application.post("/api/camera/reconnect")
    async def api_reconnect() -> dict[str, bool]:
        await service.restart("手动重连")
        return {"ok": True}

    # ---- 照片列表与单张资源 ------------------------------------------------

    def _active_record(photo_id: str) -> dict[str, Any]:
        record = history.get(photo_id)
        if record is None or record.get("status") != "active":
            raise HTTPException(status_code=404, detail="照片不存在或已从列表移除")
        return record

    async def _existing_original(record: dict[str, Any]) -> Path:
        backup_path = _record_backup_path(config_store, record)
        if backup_path is None or not await asyncio.to_thread(backup_path.is_file):
            raise HTTPException(status_code=404, detail="备份原图文件已丢失")
        return backup_path

    @application.get("/api/photos")
    async def api_list_photos() -> dict[str, Any]:
        return {"photos": history.list_active_public()}

    @application.get("/api/photos/{photo_id}/thumb")
    async def api_photo_thumb(photo_id: str) -> FileResponse:
        record = _active_record(photo_id)
        thumb_path = _record_thumb_path(history.thumbs_dir, record)
        if thumb_path is None or not await asyncio.to_thread(thumb_path.is_file):
            raise HTTPException(status_code=404, detail="缩略图尚未生成或已被移除")
        return _SafeFileResponse(
            thumb_path,
            media_type="image/jpeg",
            headers={"Cache-Control": "no-cache"},
            missing_detail="缩略图尚未生成或已被移除",
        )

    @application.get("/api/photos/{photo_id}/file")
    async def api_photo_file(photo_id: str) -> FileResponse:
        record = _active_record(photo_id)
        backup_path = await _existing_original(record)
        media_type = _safe_image_media_type(backup_path)
        return _SafeFileResponse(
            backup_path,
            media_type=media_type,
            filename=backup_path.name,
            # 非图片扩展名一律作为附件下载，绝不内联回放可执行内容
            content_disposition_type="inline" if media_type != "application/octet-stream" else "attachment",
            headers={"Cache-Control": "no-cache"},
        )

    @application.get("/api/photos/{photo_id}/download")
    async def api_photo_download(photo_id: str) -> FileResponse:
        record = _active_record(photo_id)
        backup_path = await _existing_original(record)
        return _SafeFileResponse(
            backup_path,
            filename=backup_path.name,
            content_disposition_type="attachment",
            headers={"Cache-Control": "no-cache"},
        )

    # ---- 批量流式 ZIP -------------------------------------------------------

    @application.post("/api/photos/zip")
    async def api_photos_zip(payload: ZipRequest) -> StreamingResponse:
        ids = list(dict.fromkeys(payload.ids or []))  # 去重保序
        if not ids:
            raise HTTPException(status_code=400, detail="请先选择要打包下载的照片")

        entries: list[tuple[str, Path, float | None]] = []
        used_names: set[str] = set()
        total_size = 0
        for photo_id in ids:
            record = history.get(photo_id)
            if record is None or record.get("status") != "active":
                continue  # 非 active / 不存在的 id 直接跳过
            backup_path = _record_backup_path(config_store, record)
            if backup_path is None:
                continue
            try:
                if not await asyncio.to_thread(backup_path.is_file):
                    continue  # 缺失文件跳过，不阻断其余照片
                stat = await asyncio.to_thread(backup_path.stat)
            except OSError:
                continue
            arcname = _unique_arcname(_date_folder(record), backup_path.name, used_names)
            entries.append((arcname, backup_path, stat.st_mtime))
            total_size += int(stat.st_size)

        if not entries:
            raise HTTPException(status_code=404, detail="所选照片的备份原图均不存在，无法打包下载")
        if len(entries) > ZIP_MAX_ENTRIES:
            raise HTTPException(status_code=400, detail="单次打包的照片超过 65535 张，请分批次下载")
        if total_size >= ZIP_MAX_TOTAL_BYTES:
            raise HTTPException(status_code=400, detail="所选照片总大小超过 4GB，无法打包为一个 ZIP 文件，请分批次下载")

        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        filename = f"keymission-backup-{stamp}.zip"
        headers = {
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store",
        }
        return StreamingResponse(stream_zip(entries), media_type="application/zip", headers=headers)

    # ---- 删除（墓碑语义由 HistoryStore 负责） --------------------------------

    @application.delete("/api/photos")
    async def api_delete_photos(payload: DeleteRequest | None = None) -> dict[str, Any]:
        request_data = payload if payload is not None else DeleteRequest()
        delete_backup = bool(request_data.delete_backup)
        try:
            result = await history.remove_photos(request_data.ids, delete_backup)
        except OSError as exc:
            logger.exception("移除照片后保存历史记录失败")
            raise HTTPException(status_code=500, detail=f"保存删除结果失败：{exc}") from exc

        removed = list(result.get("removed") or [])
        if removed:
            service.emit("photos_removed", {"ids": removed, "delete_backup": delete_backup})
            mode_text = "同时删除硬盘备份原文件" if delete_backup else "保留硬盘备份原图"
            service.add_log("info", f"已移除 {len(removed)} 张照片（{mode_text}）")
        failed = result.get("failed") or []
        if failed:
            service.add_log("warning", f"{len(failed)} 张照片的备份原文件删除失败，记录仍保留在列表中")
        return result

    # ---- WebSocket ----------------------------------------------------------

    @application.websocket("/ws")
    async def ws_endpoint(websocket: WebSocket) -> None:
        await websocket.accept()
        try:
            await service.add_client(websocket)
            while True:
                message = await websocket.receive()
                # 当前 Starlette 在客户端断开时返回 websocket.disconnect；旧版本会抛 WebSocketDisconnect
                if message.get("type") == "websocket.disconnect":
                    break
        except WebSocketDisconnect:
            pass
        except Exception:
            logger.debug("WebSocket 连接异常结束", exc_info=True)
        finally:
            try:
                await service.remove_client(websocket)
            except Exception:
                logger.debug("清理 WebSocket 客户端失败", exc_info=True)

    return application


app = create_app()


# ---------------------------------------------------------------------------
# 直接运行：uvicorn + 延迟打开浏览器
# ---------------------------------------------------------------------------


def _open_browser_when_ready(port: int, timeout: float = 15.0) -> None:
    """后台守护线程：轮询本地 /api/health，就绪后打开默认浏览器；任何异常静默忽略。"""
    try:
        deadline = time.monotonic() + timeout
        health_url = f"http://127.0.0.1:{port}/api/health"
        # 显式绕过系统代理：本机探活不应被 HTTP_PROXY 劫持
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            try:
                with opener.open(health_url, timeout=max(0.2, min(1.0, remaining))) as resp:
                    if getattr(resp, "status", 0) == 200:
                        webbrowser.open(f"http://localhost:{port}")
                        return
            except Exception:
                pass
            time.sleep(0.25)
    except Exception:
        pass


def _resolve_port() -> int:
    """读取 KM170_PORT；为空或非法时回退到 8000 并给出警告。"""
    raw = (os.environ.get("KM170_PORT") or "8000").strip()
    try:
        port = int(raw)
        if not 1 <= port <= 65535:
            raise ValueError
        return port
    except ValueError:
        logger.warning("KM170_PORT=%r 不是合法端口，改用默认端口 8000", raw)
        return 8000


if __name__ == "__main__":
    _port = _resolve_port()
    # KM170_NO_BROWSER 设为任意非空值即不自动打开浏览器（与 start.bat 的判定一致）
    if os.environ.get("KM170_OPEN_BROWSER") == "1" and not os.environ.get("KM170_NO_BROWSER"):
        threading.Thread(
            target=_open_browser_when_ready,
            args=(_port,),
            name="km170-open-browser",
            daemon=True,
        ).start()
    logger.info("KeyMission 170 Manager 正在启动：http://localhost:%s", _port)
    uvicorn.run(app, host="127.0.0.1", port=_port, log_level="info")
