"""安全加固回归测试：Host/Origin 校验、安全响应头、请求体上限、备份路径约束、伪装图片与解压炸弹等。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_security.py -q -p no:cacheprovider
"""
from __future__ import annotations

import asyncio
import atexit
import contextlib
import io
import json
import os
import shutil
import socket
import struct
import sys
import tempfile
import zipfile
import zlib
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# main.py 顶层会执行 app = create_app()：先把数据目录指到系统临时目录，避免在项目根生成 data/
_TMP_BASE = Path(tempfile.gettempdir())
_IMPORT_TMP = Path(tempfile.mkdtemp(prefix="km170-security-import-", dir=str(_TMP_BASE)))
os.environ.setdefault("KM170_DATA_DIR", str(_IMPORT_TMP / "data"))
atexit.register(shutil.rmtree, _IMPORT_TMP, True)

import main as main_module  # noqa: E402
from main import (  # noqa: E402
    SecurityMiddleware,
    _SafeFileResponse,
    _host_header_allowed,
    _origin_matches_host,
    _split_host_port,
    create_app,
)
from ptpip import IMAGE_EXTENSIONS, ObjectInfo, is_image_info  # noqa: E402
from storage import ConfigError, ConfigStore, HistoryStore, sanitize_filename  # noqa: E402

BASE_URL = "http://127.0.0.1"


def _dead_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextlib.asynccontextmanager
async def _api(tmp_path: Path):
    data_dir = tmp_path / "data"
    backup_dir = tmp_path / "backup"
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "config.json").write_text(
        json.dumps(
            {"camera_ip": "127.0.0.1", "camera_port": _dead_port(), "backup_dir": str(backup_dir)},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    app = create_app(data_dir)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    client = httpx.AsyncClient(transport=transport, base_url=BASE_URL, trust_env=False, timeout=10.0)
    try:
        async with app.router.lifespan_context(app):
            try:
                yield app, client, backup_dir
            finally:
                await app.state.service.stop()
    finally:
        await app.state.service.stop()
        await client.aclose()


def _photo_record(pid: str, backup_path: str | Path, filename: str) -> dict:
    return {
        "id": pid,
        "filename": filename,
        "capture_time": "2026-01-01T10:00:00",
        "added_at": "2026-01-01T10:00:01+00:00",
        "size": 10,
        "width": 10,
        "height": 10,
        "backup_path": str(backup_path),
        "source": "history",
        "status": "active",
        "thumb": None,
    }


def _object_info(filename: str, format_code: int = 0x3801) -> ObjectInfo:
    return ObjectInfo(
        storage_id=0x00010001,
        format_code=format_code,
        protection_status=0,
        size=100,
        thumb_format=0,
        thumb_size=0,
        thumb_width=0,
        thumb_height=0,
        width=1600,
        height=1200,
        bit_depth=0,
        parent_object=0,
        association_type=0,
        association_desc=0,
        sequence_number=0,
        filename=filename,
        capture_date="20260101T100000",
        modification_date="20260101T100000",
    )


# ---------------------------------------------------------------------------
# Host / Origin / WebSocket 校验
# ---------------------------------------------------------------------------


def test_host_and_origin_helpers():
    assert _split_host_port("127.0.0.1:8000") == ("127.0.0.1", 8000)
    assert _split_host_port("LOCALHOST") == ("localhost", None)
    assert _split_host_port("[::1]:8000") == ("::1", 8000)
    assert _split_host_port("evil.com:80") == ("evil.com", 80)
    for bad in ("", " ", "a b", "127.0.0.1:0", "127.0.0.1:99999", "127.0.0.1:abc", "::1", "[::1", "a/b"):
        assert _split_host_port(bad) is None, bad

    assert _host_header_allowed("127.0.0.1:8000")
    assert _host_header_allowed("localhost:8000")
    assert _host_header_allowed("[::1]:8000")
    assert not _host_header_allowed("evil.com")
    assert not _host_header_allowed("127.0.0.1.evil.com")
    assert not _host_header_allowed("")
    assert not _host_header_allowed("t")

    assert _origin_matches_host("http://127.0.0.1:8000", "127.0.0.1:8000", "http")
    assert _origin_matches_host("http://localhost:8000", "localhost:8000", "http")
    assert not _origin_matches_host("http://evil.com", "127.0.0.1:8000", "http")
    assert not _origin_matches_host("http://127.0.0.1:8001", "127.0.0.1:8000", "http")
    assert not _origin_matches_host("http://127.0.0.1:8000", "localhost:8000", "http")
    assert not _origin_matches_host("https://127.0.0.1:8000", "127.0.0.1:8000", "http")
    assert not _origin_matches_host("http://127.0.0.1.evil.com:8000", "127.0.0.1:8000", "http")
    assert not _origin_matches_host("null", "127.0.0.1:8000", "http")


def test_websocket_origin_validation_direct():
    """跨站页面发起的 WebSocket 握手被拒绝；同源或无 Origin（非浏览器客户端）放行。"""

    async def run():
        entered = []

        async def inner(scope, receive, send):
            entered.append(scope)

        async def receive():
            return {"type": "websocket.connect"}

        sent = []

        async def send(message):
            sent.append(message)

        middleware = SecurityMiddleware(inner)

        def scope(origin, host=b"127.0.0.1:8000"):
            headers = [(b"host", host)]
            if origin is not None:
                headers.append((b"origin", origin))
            return {"type": "websocket", "scheme": "ws", "headers": headers}

        await middleware(scope(b"http://evil.com"), receive, send)
        assert entered == [] and sent and sent[0]["type"] == "websocket.close"

        sent.clear()
        await middleware(scope(b"http://127.0.0.1:8000"), receive, send)
        assert len(entered) == 1 and sent == []

        sent.clear()
        await middleware(scope(None), receive, send)
        assert len(entered) == 2 and sent == []

        sent.clear()
        await middleware(scope(b"http://evil.com", host=b"evil.com"), receive, send)
        assert len(entered) == 2 and sent and sent[0]["type"] == "websocket.close"

    asyncio.run(run())


# ---------------------------------------------------------------------------
# HTTP：安全响应头、Host/Origin/Referer、请求体上限、文档端点
# ---------------------------------------------------------------------------


async def _scenario_http_security(tmp_path: Path) -> None:
    async with _api(tmp_path) as (_app, client, _backup_dir):
        # 安全响应头覆盖页面、API、404 与错误响应
        for path in ("/", "/api/health", "/api/nope", "/docs", "/redoc", "/openapi.json"):
            resp = await client.get(path)
            assert resp.headers.get("x-content-type-options") == "nosniff", path
            assert resp.headers.get("x-frame-options") == "DENY", path
            assert resp.headers.get("referrer-policy") == "no-referrer", path
            csp = resp.headers.get("content-security-policy", "")
            assert "default-src 'self'" in csp and "frame-ancestors 'none'" in csp, (path, csp)

        # 交互式文档与 OpenAPI 已关闭
        for path in ("/docs", "/redoc", "/openapi.json"):
            resp = await client.get(path)
            assert resp.status_code == 404 and "detail" in resp.json(), path

        # 非本机 Host（DNS rebinding）→ 400 中文错误
        for path in ("/", "/api/health", "/api/photos"):
            resp = await client.get(path, headers={"host": "evil.com"})
            assert resp.status_code == 400, (path, resp.text)
            assert "仅允许" in resp.json()["detail"]
            assert resp.headers.get("x-content-type-options") == "nosniff"

        # 跨站写请求（Origin / Referer 非本机）→ 403；同源或无来源头 → 放行
        cases = (
            ("POST", "/api/camera/reconnect", {}),
            ("PUT", "/api/config", {"json": {}}),
            ("DELETE", "/api/photos", {"json": {"ids": []}}),
        )
        for method, path, kwargs in cases:
            resp = await client.request(method, path, headers={"origin": "http://evil.com"}, **kwargs)
            assert resp.status_code == 403, (method, path, resp.text)
            assert "跨站" in resp.json()["detail"]
            assert resp.headers.get("x-content-type-options") == "nosniff"
            resp = await client.request(
                method, path, headers={"referer": "http://evil.com/attack.html"}, **kwargs
            )
            assert resp.status_code == 403, (method, path, resp.text)

        resp = await client.post("/api/camera/reconnect", headers={"origin": "http://127.0.0.1"})
        assert resp.status_code == 200 and resp.json() == {"ok": True}
        resp = await client.post("/api/camera/reconnect", headers={"referer": "http://127.0.0.1/"})
        assert resp.status_code == 200 and resp.json() == {"ok": True}
        resp = await client.put(
            "/api/config", json={}, headers={"origin": "http://127.0.0.1"}
        )
        assert resp.status_code == 200

        # GET 不改状态：跨站 Origin 仍返回 200（响应受浏览器同源策略限制，不可被跨站读取）
        resp = await client.get("/api/health", headers={"origin": "http://evil.com"})
        assert resp.status_code == 200 and resp.json() == {"ok": True}

        # 请求体上限：声明超大 Content-Length → 413
        big = b"{" + b" " * (1024 * 1024 + 16) + b"}"
        resp = await client.post(
            "/api/photos/zip", content=big, headers={"content-type": "application/json"}
        )
        assert resp.status_code == 413, resp.text
        assert "过大" in resp.json()["detail"]
        assert resp.headers.get("x-content-type-options") == "nosniff"

        # 分块传输（不带 Content-Length）累计超限 → 413
        async def chunks():
            yield b"x" * (600 * 1024)
            yield b"x" * (600 * 1024)

        resp = await client.post(
            "/api/photos/zip", content=chunks(), headers={"content-type": "application/json"}
        )
        assert resp.status_code == 413, resp.text
        assert "过大" in resp.json()["detail"]


def test_http_security_middleware(tmp_path):
    asyncio.run(asyncio.wait_for(_scenario_http_security(tmp_path), timeout=30))


# ---------------------------------------------------------------------------
# H-2：备份路径约束（被篡改的历史记录不得读取/打包/删除目录外文件）
# ---------------------------------------------------------------------------


async def _scenario_backup_confinement(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, backup_dir):
        history = app.state.history
        secret = tmp_path / "outside" / "secret.txt"
        secret.parent.mkdir(parents=True, exist_ok=True)
        secret.write_text("TOP-SECRET", encoding="utf-8")

        inside_dir = backup_dir / "2026-01-01"
        inside_dir.mkdir(parents=True, exist_ok=True)
        inside = inside_dir / "OK.JPG"
        inside.write_bytes(b"\xff\xd8inside-jpeg")

        await history.add(_photo_record("good", inside, "OK.JPG"))
        await history.add(_photo_record("evil", secret, "secret.txt"))

        # 正常照片可内联预览（明确 image/jpeg）
        resp = await client.get("/api/photos/good/file")
        assert resp.status_code == 200 and resp.content == inside.read_bytes()
        assert resp.headers["content-type"].startswith("image/jpeg")
        assert resp.headers.get("x-content-type-options") == "nosniff"

        # 被篡改指向备份目录外：/file、/download、ZIP 全部拒绝
        for ep in ("file", "download"):
            resp = await client.get(f"/api/photos/evil/{ep}")
            assert resp.status_code == 404, (ep, resp.text)
            assert "备份原图" in resp.json()["detail"]
            assert "TOP-SECRET" not in resp.text
        resp = await client.post("/api/photos/zip", json={"ids": ["evil"]})
        assert resp.status_code == 404
        resp = await client.post("/api/photos/zip", json={"ids": ["evil", "good"]})
        assert resp.status_code == 200, resp.text
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            assert zf.namelist() == ["2026-01-01/OK.JPG"]

        # delete_backup=true 不得删除目录外文件（按缺失处理，不报 failed）
        resp = await client.request("DELETE", "/api/photos", json={"ids": ["evil"], "delete_backup": True})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["removed"] == ["evil"] and body["backups_deleted"] == 0
        assert body["backups_missing"] == 1 and body["failed"] == []
        assert secret.read_text(encoding="utf-8") == "TOP-SECRET"

        # 切换备份目录后：旧备份目录仍受信任（旧照片可下载），无关目录仍被拒绝
        new_backup = tmp_path / "new_backup"
        resp = await client.put("/api/config", json={"backup_dir": str(new_backup)})
        assert resp.status_code == 200, resp.text
        resp = await client.get("/api/photos/good/file")
        assert resp.status_code == 200 and resp.content == inside.read_bytes()

        unrelated = tmp_path / "unrelated" / "x.jpg"
        unrelated.parent.mkdir(parents=True, exist_ok=True)
        unrelated.write_bytes(b"unrelated")
        await history.add(_photo_record("other", unrelated, "x.jpg"))
        resp = await client.get("/api/photos/other/file")
        assert resp.status_code == 404
        resp = await client.request("DELETE", "/api/photos", json={"ids": ["other"], "delete_backup": True})
        assert resp.status_code == 200
        assert unrelated.is_file() and resp.json()["backups_deleted"] == 0


def test_tampered_backup_path_cannot_escape_backup_roots(tmp_path):
    asyncio.run(asyncio.wait_for(_scenario_backup_confinement(tmp_path), timeout=30))


def test_config_trusted_backup_roots_persist_and_accumulate(tmp_path):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    old_root = tmp_path / "backup"
    new_root = tmp_path / "backup2"
    assert store.is_within_trusted_backup_roots(old_root / "2026-01-01" / "a.jpg") is True
    assert store.is_within_trusted_backup_roots(old_root) is False  # 根目录本身不算备份文件
    assert store.is_within_trusted_backup_roots(tmp_path / "other" / "a.jpg") is False
    assert store.is_within_trusted_backup_roots(old_root / ".." / "backup_evil" / "a.jpg") is False

    asyncio.run(store.update(backup_dir=str(new_root)))
    assert store.is_within_trusted_backup_roots(new_root / "2026-01-01" / "b.jpg") is True
    assert store.is_within_trusted_backup_roots(old_root / "2026-01-01" / "a.jpg") is True
    assert store.is_within_trusted_backup_roots(tmp_path / "other" / "a.jpg") is False

    # 重新加载后历史根目录仍在，且不因规范化差异反复改写文件
    reloaded = ConfigStore(data_dir, app_root=tmp_path)
    assert reloaded.is_within_trusted_backup_roots(old_root / "2026-01-01" / "a.jpg") is True
    raw1 = (data_dir / "config.json").read_bytes()
    ConfigStore(data_dir, app_root=tmp_path)
    assert (data_dir / "config.json").read_bytes() == raw1
    # 公开配置不泄漏内部白名单字段
    assert "trusted_backup_roots" not in reloaded.public_config()


def test_remove_photos_refuses_outside_backup_and_bad_thumb_paths(tmp_path):
    store = ConfigStore(tmp_path / "data", app_root=tmp_path)
    hist = HistoryStore(store)
    secret = tmp_path / "secret.txt"
    secret.write_text("keep", encoding="utf-8")
    rec = _photo_record("outside000000000001", secret, "secret.txt")
    asyncio.run(hist.add(rec))
    result = asyncio.run(hist.remove_photos([rec["id"]], delete_backup=True))
    assert result["removed"] == [rec["id"]]
    assert result["backups_deleted"] == 0 and result["backups_missing"] == 1 and result["failed"] == []
    assert secret.read_text(encoding="utf-8") == "keep"


# ---------------------------------------------------------------------------
# M-2：图片白名单；/file 内容类型；M-4：解压炸弹；L-5：文件名；L-1：备份目录保护
# ---------------------------------------------------------------------------


def test_is_image_info_uses_extension_whitelist():
    assert is_image_info(_object_info("DSCN0001.JPG")) is True
    assert is_image_info(_object_info("photo.jpeg")) is True
    assert is_image_info(_object_info("photo.PNG", 0x380B)) is True
    assert is_image_info(_object_info("RAW.DNG", 0x3811)) is True
    assert {"jpg", "jpeg", "png", "dng"} <= set(IMAGE_EXTENSIONS)
    for evil in (
        "evil.html", "evil.HTM", "evil.svg", "evil.xhtml", "evil.js", "evil.exe",
        "noext", "", "DSCN0101.THM", "CLIP.MP4", "X.LRV", "pic.jpg.html",
    ):
        assert is_image_info(_object_info(evil)) is False, evil
    # 视频格式码即使扩展名伪装成 .jpg 也拒绝
    assert is_image_info(_object_info("evil.jpg", 0x300D)) is False


async def _scenario_file_content_type(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, backup_dir):
        history = app.state.history
        day = backup_dir / "2026-01-01"
        day.mkdir(parents=True, exist_ok=True)
        html = day / "evil.html"
        html.write_text("<script>alert(1)</script>", encoding="utf-8")
        await history.add(_photo_record("html000000000000001", html, "evil.html"))
        resp = await client.get("/api/photos/html000000000000001/file")
        assert resp.status_code == 200
        # 非图片扩展名不得以 text/html 内联回放：按二进制附件下载 + nosniff
        ctype = resp.headers.get("content-type", "")
        assert not ctype.startswith("text/html") and not ctype.startswith("image/svg"), ctype
        assert ctype.startswith("application/octet-stream")
        assert resp.headers.get("content-disposition", "").lower().startswith("attachment")
        assert resp.headers.get("x-content-type-options") == "nosniff"


def test_file_endpoint_never_serves_html_inline(tmp_path):
    asyncio.run(asyncio.wait_for(_scenario_file_content_type(tmp_path), timeout=30))


# ---------------------------------------------------------------------------
# B4：/thumb、/file、/download 在 is_file 预检后文件被并发删除时返回 404 而非 500
# ---------------------------------------------------------------------------


def _asgi_http_scope(method: str = "GET", path: str = "/api/photos/x/file") -> dict:
    return {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode("latin-1"),
        "query_string": b"",
        "root_path": "",
        "headers": [],
        "client": ("127.0.0.1", 12345),
        "server": ("127.0.0.1", 8000),
    }


async def _invoke_file_response(response, *, method: str = "GET", send=None) -> list[dict]:
    messages: list[dict] = []

    async def default_send(message: dict) -> None:
        messages.append(message)

    async def receive() -> dict:
        return {"type": "http.disconnect"}

    await response(_asgi_http_scope(method=method), receive, send or default_send)
    return messages


def _assert_json_404(messages: list[dict], expected_detail: str) -> None:
    starts = [m for m in messages if m.get("type") == "http.response.start"]
    assert len(starts) == 1, messages
    assert starts[0]["status"] == 404, messages
    headers = {k.lower(): v for k, v in starts[0]["headers"]}
    assert headers[b"content-type"].startswith(b"application/json"), headers
    body = b"".join(m.get("body", b"") for m in messages if m.get("type") == "http.response.body")
    assert json.loads(body.decode("utf-8")) == {"detail": expected_detail}


async def _scenario_safe_file_response_missing(tmp_path: Path) -> None:
    # 1) 文件从一开始就不存在：打开阶段 FileNotFoundError → 404 JSON
    messages = await _invoke_file_response(_SafeFileResponse(tmp_path / "gone.jpg"))
    _assert_json_404(messages, "备份原图文件已丢失")

    # 2) 响应对象构造后、真正发送前文件被删除：GET 打开失败，HEAD 的 os.stat 抛 RuntimeError
    for method in ("GET", "HEAD"):
        race = tmp_path / f"race-{method}.jpg"
        race.write_bytes(b"\xff\xd8race")
        response = _SafeFileResponse(race)
        race.unlink()
        messages = await _invoke_file_response(response, method=method)
        _assert_json_404(messages, "备份原图文件已丢失")

    # 3) 自定义 missing_detail（/thumb 使用更贴切的提示）
    messages = await _invoke_file_response(
        _SafeFileResponse(tmp_path / "no-thumb.jpg", missing_detail="缩略图尚未生成或已被移除")
    )
    _assert_json_404(messages, "缩略图尚未生成或已被移除")


def test_safe_file_response_missing_file_returns_404_json(tmp_path):
    asyncio.run(asyncio.wait_for(_scenario_safe_file_response_missing(tmp_path), timeout=30))


async def _scenario_safe_file_response_started(tmp_path: Path) -> None:
    target = tmp_path / "ok.jpg"
    target.write_bytes(b"\xff\xd8" + b"x" * 64)
    messages: list[dict] = []

    async def broken_send(message: dict) -> None:
        messages.append(message)
        if message.get("type") == "http.response.body":
            raise RuntimeError("模拟发送中断")

    await _invoke_file_response(_SafeFileResponse(target), send=broken_send)
    # 已发出 200 响应头后出错：只记录，不重发 404、不抛异常
    assert [m["type"] for m in messages] == ["http.response.start", "http.response.body"]
    assert [m["status"] for m in messages if m["type"] == "http.response.start"] == [200]


def test_safe_file_response_does_not_resend_after_started(tmp_path):
    asyncio.run(asyncio.wait_for(_scenario_safe_file_response_started(tmp_path), timeout=30))


async def _scenario_file_endpoints_race(tmp_path: Path, monkeypatch) -> None:
    async with _api(tmp_path) as (app, client, backup_dir):
        history = app.state.history
        day = backup_dir / "2026-01-01"
        day.mkdir(parents=True, exist_ok=True)
        file_orig = day / "FILE.JPG"
        file_orig.write_bytes(b"\xff\xd8" + b"file" * 8)
        dl_orig = day / "DL.JPG"
        dl_orig.write_bytes(b"\xff\xd8" + b"download" * 8)
        thumb_name = "thumb00000000000001.jpg"
        thumb_file = history.thumbs_dir / thumb_name
        thumb_file.write_bytes(b"\xff\xd8thumb")

        await history.add(_photo_record("file000000000000001", file_orig, "FILE.JPG"))
        await history.add(_photo_record("download000000000001", dl_orig, "DL.JPG"))
        thumb_record = _photo_record("thumb00000000000001", dl_orig, "DL.JPG")
        thumb_record["thumb"] = thumb_name
        await history.add(thumb_record)

        real_cls = _SafeFileResponse
        deleted: list[Path] = []

        class _DeletingFileResponse(real_cls):
            """构造完成后立即删掉目标文件：模拟 is_file 预检通过后、发送前被 DELETE 删除的窗口。"""

            def __init__(self, path, *args, **kwargs):
                super().__init__(path, *args, **kwargs)
                target = Path(path)
                target.unlink(missing_ok=True)
                deleted.append(target)

        monkeypatch.setattr(main_module, "_SafeFileResponse", _DeletingFileResponse)

        expected = (
            ("file000000000000001", "file", "备份原图文件已丢失", file_orig),
            ("download000000000001", "download", "备份原图文件已丢失", dl_orig),
            ("thumb00000000000001", "thumb", "缩略图尚未生成或已被移除", thumb_file),
        )
        for pid, endpoint, detail, target in expected:
            assert target.is_file()
            resp = await client.get(f"/api/photos/{pid}/{endpoint}")
            assert resp.status_code == 404, (endpoint, resp.status_code, resp.text)
            assert resp.json() == {"detail": detail}
            assert resp.headers.get("content-type", "").startswith("application/json")
            assert resp.headers.get("x-content-type-options") == "nosniff"
            assert not target.exists()
        assert len(deleted) == 3

        # 记录指向早已删除的文件：预检分支同样 404，不返回 500
        gone = day / "GONE.JPG"
        await history.add(_photo_record("gone000000000000001", gone, "GONE.JPG"))
        for endpoint in ("file", "download"):
            resp = await client.get(f"/api/photos/gone000000000000001/{endpoint}")
            assert resp.status_code == 404, (endpoint, resp.status_code, resp.text)
            assert resp.json() == {"detail": "备份原图文件已丢失"}


def test_file_endpoints_return_404_when_file_vanishes_during_send(tmp_path, monkeypatch):
    asyncio.run(asyncio.wait_for(_scenario_file_endpoints_race(tmp_path, monkeypatch), timeout=30))


def _bomb_png(width: int = 9500, height: int = 9500) -> bytes:
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", zlib.compress(b"\x00" * 16))
        + chunk(b"IEND", b"")
    )


def test_decompression_bomb_rejected_for_thumbnail(tmp_path):
    store = ConfigStore(tmp_path / "data", app_root=tmp_path)
    hist = HistoryStore(store)
    bomb = tmp_path / "bomb.png"
    bomb.write_bytes(_bomb_png())
    name, w, h = asyncio.run(hist.generate_thumbnail(bomb, "bomb000000000000001"))
    assert name is None and (w, h) == (None, None)
    assert not (hist.thumbs_dir / "bomb000000000000001.jpg").exists()

    # 正常小图仍能生成缩略图与显示宽高
    from PIL import Image

    small = tmp_path / "small.jpg"
    Image.new("RGB", (320, 240), (200, 100, 50)).save(small, "JPEG")
    name, w, h = asyncio.run(hist.generate_thumbnail(small, "small00000000000001"))
    assert name == "small00000000000001.jpg" and (w, h) == (320, 240)
    assert (hist.thumbs_dir / name).is_file()


def test_sanitize_filename_windows_devices_and_bidi():
    assert sanitize_filename("CONIN$.jpg") == "_CONIN$.jpg"
    assert sanitize_filename("conout$.jpg") == "_conout$.jpg"
    assert sanitize_filename("COM1 .jpg") == "_COM1 .jpg"
    assert sanitize_filename("COM¹.jpg") == "_COM¹.jpg"
    assert sanitize_filename("LPT².txt") == "_LPT².txt"
    assert sanitize_filename("photo\u202egpj.exe") == "photogpj.exe"
    assert sanitize_filename("DSCN0001.JPG") == "DSCN0001.JPG"
    assert sanitize_filename("../../etc/passwd") == "passwd"


def test_backup_dir_rejects_drive_root_and_system_dirs(tmp_path):
    store = ConfigStore(tmp_path / "data", app_root=tmp_path)
    drive_root = Path(tmp_path.anchor)  # 当前盘符根，例如 E:\
    with pytest.raises(ConfigError):
        asyncio.run(store.update(backup_dir=str(drive_root)))
    sysroot = os.environ.get("SystemRoot") or os.environ.get("WINDIR")
    if sysroot:
        with pytest.raises(ConfigError):
            asyncio.run(store.update(backup_dir=os.path.join(sysroot, "km170-should-not-create")))
        assert not os.path.exists(os.path.join(sysroot, "km170-should-not-create"))
    ok = tmp_path / "ok_backup"
    cfg = asyncio.run(store.update(backup_dir=str(ok)))
    assert cfg["backup_dir"] == str(ok) and ok.is_dir()


def test_cleanup_stale_part_files(tmp_path):
    from storage import cleanup_stale_part_files

    backup_root = tmp_path / "backup"
    day = backup_root / "2026-01-01"
    day.mkdir(parents=True)
    part = day / "DSCN0001.JPG.part"
    part.write_bytes(b"partial")
    keep = day / "DSCN0001.JPG"
    keep.write_bytes(b"done")
    other = backup_root / "notes" / "x.part"
    other.parent.mkdir(parents=True)
    other.write_bytes(b"keep")  # 非日期目录下的 .part 不属于本应用产物，不动
    assert cleanup_stale_part_files(backup_root) == 1
    assert not part.exists() and keep.is_file() and other.is_file()
    assert cleanup_stale_part_files(tmp_path / "missing") == 0
