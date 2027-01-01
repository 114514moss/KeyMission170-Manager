"""API 输入校验快速 pytest：基础端点、PUT /api/config 穷举、照片资源、ZIP、删除、404/405/非法 JSON。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_api_validation.py -q -p no:cacheprovider

约定：
  * 进程内 create_app(data_dir) + app.router.lifespan_context(app) + httpx ASGITransport(trust_env=False)；
    ASGITransport 设 raise_app_exceptions=False，让未预期异常以 500 JSON 出现在断言里而不是直接抛出；
  * 不做真实相机同步：初始 camera_port 指向一个刚释放的本机端口，后台连接立即被拒并进入退避，
    lifespan 退出时 stop 毫秒级返回；
  * 照片直接经 HistoryStore.add 构造记录与小文件，全部落在 tmp_path（系统临时目录）；
  * 按接口契约（见 README §5 与 main.py 注释）编写；端口严格整数回归用例见 BUG-1 / BUG-2
    （曾复现的浮点截断与 inf 溢出 500 已在 storage.py 的 _validate_port 修复，用例保留为回归断言）。
"""
from __future__ import annotations

import asyncio
import atexit
import contextlib
import io
import json
import os
import re
import shutil
import socket
import sys
import tempfile
import zipfile
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# main.py 顶层会执行 app = create_app()：先把数据目录指到系统临时目录，避免在项目根生成 data/
_TMP_BASE = Path(tempfile.gettempdir())
_IMPORT_TMP = Path(tempfile.mkdtemp(prefix="km170-apival-import-", dir=str(_TMP_BASE)))
os.environ.setdefault("KM170_DATA_DIR", str(_IMPORT_TMP / "data"))
atexit.register(shutil.rmtree, _IMPORT_TMP, True)

from main import create_app  # noqa: E402

BASE_URL = "http://127.0.0.1"
CJK_RE = re.compile(r"[\u4e00-\u9fff]")
JSON_CT = {"content-type": "application/json"}


# ---------------------------------------------------------------------------
# 通用辅助
# ---------------------------------------------------------------------------


def _dead_port() -> int:
    """占用后立即释放一个本机端口：后续连接必然被拒绝（不触发真实相机等待）。"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _run(coro, timeout: float = 30.0) -> None:
    asyncio.run(asyncio.wait_for(coro, timeout=timeout))


def _disk_config(data_dir: Path) -> str:
    return (data_dir / "config.json").read_text(encoding="utf-8")


def _same_path(a: str | Path, b: str | Path) -> bool:
    return os.path.normcase(str(Path(a).resolve())) == os.path.normcase(str(Path(b).resolve()))


async def _get_cfg(client: httpx.AsyncClient) -> dict:
    resp = await client.get("/api/config")
    assert resp.status_code == 200, f"GET /api/config -> {resp.status_code}: {resp.text}"
    return resp.json()


def _assert_cn_error(resp: httpx.Response, status: int, *keywords: str) -> str:
    """断言错误响应：状态码、JSON 结构仅含 detail、detail 为中文可读文本且包含关键词。"""
    assert resp.status_code == status, f"期望 {status}，实际 {resp.status_code}: {resp.text[:400]}"
    ctype = resp.headers.get("content-type", "")
    assert ctype.startswith("application/json"), f"错误响应应为 JSON，实际 Content-Type={ctype!r}"
    data = resp.json()
    assert isinstance(data, dict) and set(data) == {"detail"}, f"错误响应结构应仅为 {{'detail': ...}}: {data!r}"
    detail = data["detail"]
    assert isinstance(detail, str) and CJK_RE.search(detail), f"detail 应为中文可读文本: {detail!r}"
    for kw in keywords:
        assert kw in detail, f"detail 缺少关键词 {kw!r}: {detail!r}"
    return detail


async def _assert_config_unchanged(client: httpx.AsyncClient, data_dir: Path, raw_before: str, cfg_before: dict) -> None:
    assert _disk_config(data_dir) == raw_before, "失败请求不得改写 config.json"
    assert await _get_cfg(client) == cfg_before, "失败请求不得修改内存配置"


@contextlib.asynccontextmanager
async def _api(tmp_path: Path, *, stop_service: bool = False):
    """在 tmp_path 下建独立 data 目录 → create_app → 进入 lifespan，产出 (app, client, env)。"""
    data_dir = tmp_path / "data"
    backup_dir = tmp_path / "backup"
    data_dir.mkdir(parents=True, exist_ok=True)
    port = _dead_port()
    (data_dir / "config.json").write_text(
        json.dumps(
            {"camera_ip": "127.0.0.1", "camera_port": port, "backup_dir": str(backup_dir)},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    app = create_app(data_dir)
    # 相对 backup_dir 以 ConfigStore.app_root 解析（storage.py:193-199/245-246）；改指 tmp_path 避免写入项目根
    app.state.config_store.app_root = tmp_path
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    client = httpx.AsyncClient(transport=transport, base_url=BASE_URL, trust_env=False, timeout=10.0)
    env = {"data_dir": data_dir, "backup_dir": backup_dir, "port": port}
    try:
        async with app.router.lifespan_context(app):
            if stop_service:
                await app.state.service.stop()
            try:
                yield app, client, env
            finally:
                await app.state.service.stop()
    finally:
        await app.state.service.stop()
        await client.aclose()


async def _add_photo(
    app,
    root: Path,
    *,
    pid: str,
    filename: str = "DSCN0001.JPG",
    day: str = "2026-01-01",
    capture_time: str | None = None,
    backup_bytes: bytes = b"fake-jpeg-bytes",
    write_backup: bool = True,
    write_thumb: bool = True,
    thumb_bytes: bytes = b"thumb-bytes",
    **overrides,
) -> dict:
    """直接构造一条 history 记录与小文件（不经过相机同步）。"""
    backup = root / "backup" / day / filename
    backup_path = ""
    if write_backup:
        backup.parent.mkdir(parents=True, exist_ok=True)
        backup.write_bytes(backup_bytes)
        backup_path = str(backup)
    record = {
        "id": pid,
        "filename": filename,
        "capture_time": capture_time if capture_time is not None else f"{day}T10:00:00",
        "added_at": f"{day}T10:00:01+00:00",
        "size": len(backup_bytes),
        "width": 320,
        "height": 240,
        "backup_path": backup_path,
        "source": "history",
        "status": "active",
        "thumb": f"{pid}.jpg" if write_thumb else None,
    }
    if write_thumb:
        thumbs = app.state.history.thumbs_dir
        thumbs.mkdir(parents=True, exist_ok=True)
        (thumbs / f"{pid}.jpg").write_bytes(thumb_bytes)
    record.update(overrides)
    await app.state.history.add(record)
    return record


# ---------------------------------------------------------------------------
# 1. 页面与基础探活
# ---------------------------------------------------------------------------


async def _scenario_static_and_basic(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        page = await client.get("/")
        assert page.status_code == 200
        ctype = page.headers.get("content-type", "").lower()
        assert ctype.startswith("text/html") and "utf-8" in ctype, ctype
        assert page.headers.get("cache-control") == "no-cache", page.headers
        assert "<html" in page.text.lower() and "KeyMission" in page.text

        fav = await client.get("/favicon.ico")
        assert fav.status_code == 204 and fav.content == b""

        health = await client.get("/api/health")
        assert health.status_code == 200 and health.json() == {"ok": True}

        cfg = await _get_cfg(client)
        assert set(cfg) == {"camera_ip", "camera_port", "backup_dir", "backup_dir_resolved"}
        assert cfg["camera_ip"] == "127.0.0.1" and cfg["camera_port"] == env["port"]
        assert cfg["backup_dir"] == str(env["backup_dir"])
        assert _same_path(cfg["backup_dir_resolved"], env["backup_dir"])
        disk = json.loads(_disk_config(env["data_dir"]))
        guid = disk["client_guid"]
        assert len(guid) == 32
        raw_cfg = await client.get("/api/config")
        assert "client_guid" not in raw_cfg.text and guid not in raw_cfg.text

        photos = await client.get("/api/photos")
        assert photos.status_code == 200 and photos.json() == {"photos": []}
        state = await client.get("/api/state")
        assert state.status_code == 200
        snapshot = state.json()
        assert set(snapshot) == {"status", "progress", "photos", "config", "logs"}
        assert snapshot["photos"] == [] and snapshot["config"] == cfg


# ---------------------------------------------------------------------------
# 2. PUT /api/config：非法 IP / 合法主机名 / 部分更新
# ---------------------------------------------------------------------------


async def _scenario_invalid_ip(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        raw0 = _disk_config(env["data_dir"])
        cfg0 = await _get_cfg(client)
        cases = [
            ("", "不能为空"),
            ("   ", "不能为空"),
            ("\t\n", "不能为空"),
            ("http://192.168.1.1", "格式不正确"),
            ("https://192.168.1.1", "格式不正确"),
            ("ftp://192.168.1.1", "格式不正确"),
            ("192.168.1.1/photo", "格式不正确"),
            ("192.168.1.1\\photo", "格式不正确"),
            ("192.168.1.1:15740", "格式不正确"),
            ("192.168.1.1 2", "格式不正确"),
            ("相机.local", "格式不正确"),
            ("my_cam.local", "格式不正确"),
            ("-bad.local", "格式不正确"),
            ("a" * 254, "格式不正确"),
            ("a" * 300, "格式不正确"),
        ]
        for bad_ip, keyword in cases:
            resp = await client.put("/api/config", json={"camera_ip": bad_ip})
            _assert_cn_error(resp, 400, "IP", keyword)
            await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)


async def _scenario_valid_hosts_and_partial_updates(tmp_path: Path) -> None:
    # 停掉后台服务后再改主机名：避免 my-cam.local 触发真实 DNS/TCP（restart 在服务未启动时为空操作，camera_service.py:315）
    async with _api(tmp_path / "hosts", stop_service=True) as (app, client, env):
        for host in ("localhost", "my-cam.local", "10.0.0.5", " 127.0.0.1 "):
            resp = await client.put("/api/config", json={"camera_ip": host})
            assert resp.status_code == 200, f"{host!r} -> {resp.status_code}: {resp.text}"
            expect = host.strip()
            body = resp.json()
            assert body["camera_ip"] == expect and body["camera_port"] == env["port"]
            assert json.loads(_disk_config(env["data_dir"]))["camera_ip"] == expect
            assert (await _get_cfg(client))["camera_ip"] == expect

    async with _api(tmp_path / "partial") as (app, client, env):
        cfg0 = await _get_cfg(client)
        # 仅改 IP：127.0.0.2 属本机回环，后台重连立即被拒
        resp = await client.put("/api/config", json={"camera_ip": "127.0.0.2"})
        assert resp.status_code == 200, resp.text
        cfg1 = resp.json()
        assert cfg1["camera_ip"] == "127.0.0.2"
        assert cfg1["camera_port"] == cfg0["camera_port"] and cfg1["backup_dir"] == cfg0["backup_dir"]
        disk1 = json.loads(_disk_config(env["data_dir"]))
        assert disk1["camera_ip"] == "127.0.0.2" and disk1["camera_port"] == cfg0["camera_port"]
        assert disk1["backup_dir"] == cfg0["backup_dir"] and len(disk1["client_guid"]) == 32

        # 仅改端口（写回原死端口，不引入新连接目标）
        resp = await client.put("/api/config", json={"camera_port": env["port"]})
        assert resp.status_code == 200, resp.text
        cfg2 = resp.json()
        assert cfg2["camera_ip"] == "127.0.0.2" and cfg2["camera_port"] == env["port"]
        assert cfg2["backup_dir"] == cfg0["backup_dir"]
        assert json.loads(_disk_config(env["data_dir"]))["camera_port"] == env["port"]

        # 仅改备份目录：其他字段不变，目录被创建且落盘
        bd2 = tmp_path / "only-backup"
        resp = await client.put("/api/config", json={"backup_dir": str(bd2)})
        assert resp.status_code == 200, resp.text
        cfg3 = resp.json()
        assert cfg3["camera_ip"] == "127.0.0.2" and cfg3["camera_port"] == env["port"]
        assert cfg3["backup_dir"] == str(bd2) and _same_path(cfg3["backup_dir_resolved"], bd2)
        assert bd2.is_dir()
        disk3 = json.loads(_disk_config(env["data_dir"]))
        assert disk3["backup_dir"] == str(bd2) and disk3["camera_ip"] == "127.0.0.2"
        assert disk3["client_guid"] == disk1["client_guid"]


# ---------------------------------------------------------------------------
# 3. PUT /api/config：端口穷举
# ---------------------------------------------------------------------------


async def _scenario_port_validation(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        raw0 = _disk_config(env["data_dir"])
        cfg0 = await _get_cfg(client)
        # 越界整数 → 400 + 范围中文提示
        for port in (-1, 0, 65536, 70000, 10**30):
            resp = await client.put("/api/config", json={"camera_port": port})
            _assert_cn_error(resp, 400, "端口", "1~65535")
            await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)
        # 非整数类型（含 bool、容器、非数字字符串）→ 400 + 类型中文提示
        for port in (True, False, [], [15740], {}, {"port": 1}, "abc", "", "  ", "12.5", "1e3"):
            resp = await client.put("/api/config", json={"camera_port": port})
            _assert_cn_error(resp, 400, "端口", "整数")
            await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)
        # null 视为“未提供”：200 且配置与磁盘均不变
        resp = await client.put("/api/config", json={"camera_port": None})
        assert resp.status_code == 200, resp.text
        assert resp.json() == cfg0
        await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)

        # 合法端口：整数与数字字符串统一规范化为 int（含边界 1 / 65535）
        for value, expect in (("15740", 15740), (1, 1), (65535, 65535), (" 15741 ", 15741)):
            resp = await client.put("/api/config", json={"camera_port": value})
            assert resp.status_code == 200, f"{value!r} -> {resp.status_code}: {resp.text}"
            body = resp.json()
            assert body["camera_port"] == expect and type(body["camera_port"]) is int
            disk = json.loads(_disk_config(env["data_dir"]))
            assert disk["camera_port"] == expect and type(disk["camera_port"]) is int
            assert body["camera_ip"] == cfg0["camera_ip"] and body["backup_dir"] == cfg0["backup_dir"]

        # 混合更新原子性：合法 IP + 非法端口 → 整体拒绝，不得先改 IP 或先建目录
        cfg_before = await _get_cfg(client)
        raw_before = _disk_config(env["data_dir"])
        resp = await client.put("/api/config", json={"camera_ip": "10.9.8.7", "camera_port": 99999})
        _assert_cn_error(resp, 400, "端口")
        side_dir = tmp_path / "never-created"
        resp = await client.put("/api/config", json={"backup_dir": str(side_dir), "camera_port": 0})
        _assert_cn_error(resp, 400, "端口")
        assert not side_dir.exists(), "校验失败前不应创建备份目录"
        await _assert_config_unchanged(client, env["data_dir"], raw_before, cfg_before)
        assert cfg_before["camera_ip"] == "127.0.0.1" and cfg_before["backup_dir"] == cfg0["backup_dir"]


# ---------------------------------------------------------------------------
# 4. PUT /api/config：{}、未知字段、null、部分字段
# ---------------------------------------------------------------------------


async def _scenario_empty_unknown_null_fields(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        raw0 = _disk_config(env["data_dir"])
        cfg0 = await _get_cfg(client)
        for payload in (
            {},
            {"unknown": 1},
            {"foo": "bar", "camera_ips": "1.2.3.4"},
            {"camera_ip": None, "camera_port": None, "backup_dir": None},
        ):
            resp = await client.put("/api/config", json=payload)
            assert resp.status_code == 200, f"{payload} -> {resp.status_code}: {resp.text}"
            assert resp.json() == cfg0
            await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)

        # 未知字段与合法字段并存：忽略未知字段，合法字段生效
        resp = await client.put("/api/config", json={"camera_ip": "127.0.0.2", "bogus": True})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["camera_ip"] == "127.0.0.2"
        assert body["camera_port"] == cfg0["camera_port"] and body["backup_dir"] == cfg0["backup_dir"]
        disk = json.loads(_disk_config(env["data_dir"]))
        assert disk["camera_ip"] == "127.0.0.2" and "bogus" not in disk


# ---------------------------------------------------------------------------
# 5. PUT /api/config：backup_dir 穷举
# ---------------------------------------------------------------------------


async def _scenario_backup_dir_validation(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        raw0 = _disk_config(env["data_dir"])
        cfg0 = await _get_cfg(client)
        # 空 / 空白
        for value in ("", "   ", "\t \n"):
            resp = await client.put("/api/config", json={"backup_dir": value})
            _assert_cn_error(resp, 400, "备份目录", "不能为空")
            await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)

        # 指向已有文件 / 父路径是文件 / 含双引号（Windows 非法字符，WinError 123）
        existing_file = tmp_path / "not_a_dir.txt"
        existing_file.write_text("x", encoding="utf-8")
        for value in (
            str(existing_file),
            str(existing_file / "sub"),
            str(tmp_path / 'quo"ted'),
        ):
            resp = await client.put("/api/config", json={"backup_dir": value})
            _assert_cn_error(resp, 400, "备份目录")
            await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)
        assert existing_file.is_file() and not (tmp_path / 'quo"ted').exists()

        # NUL 字节：路径非法，400 中文兜底（main.py:182-191 翻译非中文异常），不得 500
        resp = await client.put("/api/config", json={"backup_dir": str(tmp_path / "nul\x00dir")})
        _assert_cn_error(resp, 400)
        await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)

        # 不存在的多级目录：自动创建并持久化
        target = tmp_path / "new-backups" / "nested"
        assert not target.exists()
        resp = await client.put("/api/config", json={"backup_dir": str(target)})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["backup_dir"] == str(target) and _same_path(body["backup_dir_resolved"], target)
        assert target.is_dir()
        assert json.loads(_disk_config(env["data_dir"]))["backup_dir"] == str(target)
        assert (await _get_cfg(client))["backup_dir_resolved"] == body["backup_dir_resolved"]

        # 相对路径：按 app_root（此处为 tmp_path）解析，原始字符串原样落盘
        rel = "rel-backups/sub"
        resp = await client.put("/api/config", json={"backup_dir": rel})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        expect_dir = (tmp_path / "rel-backups" / "sub").resolve()
        assert body["backup_dir"] == rel
        assert _same_path(body["backup_dir_resolved"], expect_dir)
        assert expect_dir.is_dir()
        assert json.loads(_disk_config(env["data_dir"]))["backup_dir"] == rel


# ---------------------------------------------------------------------------
# 6. PUT /api/config：非法 JSON / 非对象 body / 字段类型错误
# ---------------------------------------------------------------------------


async def _scenario_invalid_json_and_types(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        raw0 = _disk_config(env["data_dir"])
        cfg0 = await _get_cfg(client)
        for raw in (b"{not json", b'{"camera_ip": }', b"[1, 2", b"   "):
            resp = await client.put("/api/config", content=raw, headers=JSON_CT)
            detail = _assert_cn_error(resp, 422)
            assert detail == "请求体不是合法的 JSON 格式", (raw, detail)
        # 空 body 视为缺失请求体
        resp = await client.put("/api/config", content=b"", headers=JSON_CT)
        _assert_cn_error(resp, 422, "请求参数格式不正确")
        # 语法合法但非 JSON 对象
        for raw in (b"[]", b'"abc"', b"123", b"null"):
            resp = await client.put("/api/config", content=raw, headers=JSON_CT)
            detail = _assert_cn_error(resp, 422)
            assert "请求参数格式不正确" in detail, (raw, detail)
        # 非 JSON Content-Type 的无效文本
        resp = await client.put("/api/config", content=b"hello", headers={"content-type": "text/plain"})
        _assert_cn_error(resp, 422, "请求参数格式不正确")
        # 字段类型错误：中文 detail 指出字段名，422
        for payload, field in (
            ({"camera_ip": 12345}, "camera_ip"),
            ({"camera_ip": ["10.0.0.1"]}, "camera_ip"),
            ({"backup_dir": 123}, "backup_dir"),
            ({"backup_dir": ["E:\\x"]}, "backup_dir"),
            ({"backup_dir": {"path": "E:\\x"}}, "backup_dir"),
        ):
            resp = await client.put("/api/config", json=payload)
            _assert_cn_error(resp, 422, "请求参数格式不正确", field)
        # 无 body：422 中文提示（不是 500）
        resp = await client.put("/api/config")
        _assert_cn_error(resp, 422, "请求参数格式不正确")
        await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)


# ---------------------------------------------------------------------------
# 7. 端口严格整数回归（探针阶段曾复现两处缺陷；现行 storage.py:222-237 已修复；断言 400 + 中文 detail + 配置不变）
# ---------------------------------------------------------------------------


async def _scenario_fractional_port_rejected(tmp_path: Path) -> None:
    """BUG-1 回归：小数端口必须 400 + 中文 detail，不得被 int() 截断接受。

    契约：端口必须是 1~65535 的整数（main.py 注释明确“小数…交给 ConfigStore 统一给出中文校验信息”）。
    早期实现用 `int(value)` 把 15740.5 → 15740、1.5 → 1 静默接受并持久化；现行 storage.py 的
    `_validate_port` 先做类型判定，本用例锁定修复。
    """
    async with _api(tmp_path) as (app, client, env):
        for value in (1.5, 15740.5, 65535.9, 15740.0):
            raw_before = _disk_config(env["data_dir"])
            cfg_before = await _get_cfg(client)
            resp = await client.put("/api/config", json={"camera_port": value})
            assert resp.status_code == 400, (
                f"小数端口 {value!r} 应返回 400 中文校验错误，实际 {resp.status_code}: {resp.text}"
                "（storage.py:222-237 不得 int() 截断浮点）"
            )
            _assert_cn_error(resp, 400, "端口", "整数")
            await _assert_config_unchanged(client, env["data_dir"], raw_before, cfg_before)


async def _scenario_infinite_port_rejected(tmp_path: Path) -> None:
    """BUG-2 回归：合法 JSON 数字溢出为 inf 时必须 400 + 中文 detail，不得 500。

    契约：客户端输入错误应 4xx 中文提示且不改配置。`1e309` 是合法 JSON 数字，Python json.loads
    解析为 inf；早期实现 storage.py `int(inf)` 抛 OverflowError，main.py:241 只捕获
    (ConfigError, ValueError) / OSError，最终落入 main.py:197-200 的 500 兜底（本次探测已复现 500）。
    现行 storage.py:222-237 在转换前拒绝非 int / 纯整数字符串，本用例锁定修复。
    """
    async with _api(tmp_path) as (app, client, env):
        for raw in (b'{"camera_port": 1e309}', b'{"camera_port": -1e309}', b'{"camera_port": Infinity}'):
            raw_before = _disk_config(env["data_dir"])
            cfg_before = await _get_cfg(client)
            resp = await client.put("/api/config", content=raw, headers=JSON_CT)
            assert resp.status_code == 400, (
                f"{raw!r} 应返回 400 中文校验错误，实际 {resp.status_code}: {resp.text}"
                "（storage.py:222-237 不得因 int(inf) 抛 OverflowError 落入 500，见 main.py:197-200）"
            )
            _assert_cn_error(resp, 400, "端口")
            await _assert_config_unchanged(client, env["data_dir"], raw_before, cfg_before)


# ---------------------------------------------------------------------------
# 8. 照片资源端点：不存在 id / 穿越 id / 篡改与缺失文件 / 正常读取
# ---------------------------------------------------------------------------


async def _scenario_photo_missing_and_traversal(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        for pid in ("deadbeef", "0123456789abcdef0123", "does-not-exist"):
            for endpoint in ("thumb", "file", "download"):
                resp = await client.get(f"/api/photos/{pid}/{endpoint}")
                _assert_cn_error(resp, 404, "照片不存在")

        guid = json.loads(_disk_config(env["data_dir"]))["client_guid"]
        traversal_paths = [
            "/api/photos/..%2F..%2F/thumb",
            "/api/photos/%2e%2e%2f%2e%2e%2f/file",
            "/api/photos/..%5C..%5C..%5C/download",
            "/api/photos/%2E%2E/thumb",              # 单段 ".." → 路由命中后查无此 id
            "/api/photos/%2E%2E/file",
            "/api/photos/%00/thumb",                 # NUL 字节
            "/api/photos/abc%00def/file",
            "/api/photos/" + "a" * 400 + "/thumb",   # 超长 id
            "/api/photos/" + "b" * 2000 + "/download",
            "/api/photos/..%2Fconfig.json",          # 试图读取数据目录 config.json
            "/api/photos/%2e%2e%2f%2e%2e%2fconfig.json/thumb",
            "/api/photos/a/b/thumb",                 # 多余路径段
        ]
        for path in traversal_paths:
            resp = await client.get(path)
            _assert_cn_error(resp, 404)
            assert guid not in resp.text and "client_guid" not in resp.text, f"响应泄漏配置: {path}"
            assert "Traceback" not in resp.text


async def _scenario_photo_serve_files(tmp_path: Path) -> None:
    pid = "a" * 20
    payload = b"\xff\xd8\xff\xe0fake-jpeg-\x00\x01\x02binary"
    thumb = b"\xff\xd8thumb-bytes"
    async with _api(tmp_path) as (app, client, env):
        await _add_photo(app, tmp_path, pid=pid, backup_bytes=payload, thumb_bytes=thumb)
        listing = await client.get("/api/photos")
        assert listing.status_code == 200
        photos = listing.json()["photos"]
        assert [p["id"] for p in photos] == [pid]
        p = photos[0]
        assert p["filename"] == "DSCN0001.JPG" and p["has_thumb"] is True
        assert p["thumb_url"] == f"/api/photos/{pid}/thumb"
        assert p["preview_url"] == f"/api/photos/{pid}/file"
        assert p["download_url"] == f"/api/photos/{pid}/download"

        t = await client.get(p["thumb_url"])
        assert t.status_code == 200 and t.content == thumb
        assert t.headers["content-type"].startswith("image/jpeg")
        assert t.headers.get("cache-control") == "no-cache"

        f = await client.get(p["preview_url"])
        assert f.status_code == 200 and f.content == payload
        assert f.headers.get("cache-control") == "no-cache"
        cd = f.headers.get("content-disposition", "").lower()
        assert cd.startswith("inline") and "dscn0001.jpg" in cd, cd

        d = await client.get(p["download_url"])
        assert d.status_code == 200 and d.content == payload
        assert d.headers.get("cache-control") == "no-cache"
        cd = d.headers.get("content-disposition", "").lower()
        assert cd.startswith("attachment") and "dscn0001.jpg" in cd, cd


async def _scenario_photo_tampered_and_missing_files(tmp_path: Path) -> None:
    p_tamper, p_nothumb, p_nobackup, p_deleted, p_nul = ("1" * 20, "2" * 20, "3" * 20, "4" * 20, "5" * 20)
    async with _api(tmp_path) as (app, client, env):
        # 每条记录使用不同文件名，避免共享同一备份原图路径互相干扰
        await _add_photo(app, tmp_path, pid=p_tamper, filename="DSCN0001.JPG", write_thumb=False, thumb="../config.json")
        await _add_photo(app, tmp_path, pid=p_nothumb, filename="DSCN0002.JPG", write_thumb=False, thumb=f"{p_nothumb}.jpg")
        rec_nobackup = await _add_photo(app, tmp_path, pid=p_nobackup, filename="DSCN0003.JPG")
        Path(rec_nobackup["backup_path"]).unlink()
        await _add_photo(app, tmp_path, pid=p_deleted, filename="DSCN0004.JPG", status="deleted")
        await _add_photo(app, tmp_path, pid=p_nul, filename="DSCN0005.JPG", backup_path="a\x00b")

        # 被篡改的 thumb（../config.json）与缺失缩略图：均 404，绝不泄漏 config.json 内容
        for pid in (p_tamper, p_nothumb):
            resp = await client.get(f"/api/photos/{pid}/thumb")
            _assert_cn_error(resp, 404, "缩略图")
            assert "client_guid" not in resp.text

        # 记录 active 但备份原图丢失：/file 与 /download 均 404
        for ep in ("file", "download"):
            resp = await client.get(f"/api/photos/{p_nobackup}/{ep}")
            _assert_cn_error(resp, 404, "备份原图")

        # 非 active 记录（已墓碑）：三个端点一律 404“照片不存在或已从列表移除”
        for ep in ("thumb", "file", "download"):
            resp = await client.get(f"/api/photos/{p_deleted}/{ep}")
            _assert_cn_error(resp, 404, "照片不存在")

        # backup_path 含 NUL：_record_backup_path 拒绝（main.py:105-110）→ 404“备份原图文件已丢失”
        for ep in ("file", "download"):
            resp = await client.get(f"/api/photos/{p_nul}/{ep}")
            _assert_cn_error(resp, 404, "备份原图")

        # 列表只暴露 active 记录
        active_ids = {p["id"] for p in (await client.get("/api/photos")).json()["photos"]}
        assert p_deleted not in active_ids and p_tamper in active_ids


# ---------------------------------------------------------------------------
# 9. POST /api/photos/zip：校验、去重、跳过失效项与打包内容
# ---------------------------------------------------------------------------


async def _scenario_zip_validation(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        # 无 body：FastAPI 校验层 422 中文提示（ZipRequest 仍要求 JSON 对象）
        resp = await client.post("/api/photos/zip")
        _assert_cn_error(resp, 422, "请求参数格式不正确")
        # 合法 JSON 对象但未选照片 → 400
        for payload in ({}, {"ids": []}, {"ids": None}):
            resp = await client.post("/api/photos/zip", json=payload)
            _assert_cn_error(resp, 400, "请先选择要打包下载的照片")
        # 非法 JSON / 非对象 JSON
        resp = await client.post("/api/photos/zip", content=b"{oops", headers=JSON_CT)
        assert _assert_cn_error(resp, 422) == "请求体不是合法的 JSON 格式"
        resp = await client.post("/api/photos/zip", json=[])
        _assert_cn_error(resp, 422, "请求参数格式不正确")
        # 非字符串 ids（含布尔、null、嵌套）
        for bad in ([1, 2], [None], [True], "abc", {"a": 1}, 123, [["x"]]):
            resp = await client.post("/api/photos/zip", json={"ids": bad})
            detail = _assert_cn_error(resp, 422, "请求参数格式不正确")
            assert "ids" in detail, (bad, detail)
        # 全部为不存在的 id → 404
        resp = await client.post("/api/photos/zip", json={"ids": ["nope", "also-missing"]})
        _assert_cn_error(resp, 404, "所选照片的备份原图均不存在")


async def _scenario_zip_valid_dedup(tmp_path: Path) -> None:
    p1, p2, p3 = "a" * 20, "b" * 20, "c" * 20
    data1 = b"first-jpeg-data"
    async with _api(tmp_path) as (app, client, env):
        await _add_photo(app, tmp_path, pid=p1, filename="DSCN0001.JPG", day="2026-01-01", backup_bytes=data1)

        # 重复 ids：去重保序，ZIP 只含一个条目
        resp = await client.post("/api/photos/zip", json={"ids": [p1, p1, p1]})
        assert resp.status_code == 200, resp.text
        assert resp.headers["content-type"].startswith("application/zip")
        assert resp.headers.get("cache-control") == "no-store"
        cd = resp.headers.get("content-disposition", "")
        assert "attachment" in cd and ".zip" in cd and "keymission-backup-" in cd, cd
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            assert zf.testzip() is None
            assert zf.namelist() == ["2026-01-01/DSCN0001.JPG"]
            assert zf.read("2026-01-01/DSCN0001.JPG") == data1

        # 重复 + 不存在混合：不存在 id 跳过，重复去重
        resp = await client.post("/api/photos/zip", json={"ids": [p1, "nope", p1]})
        assert resp.status_code == 200, resp.text
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            assert zf.namelist() == ["2026-01-01/DSCN0001.JPG"]

        # 记录 active 但未写备份文件 → 单独打包 404；与有效 id 混合时跳过
        await _add_photo(app, tmp_path, pid=p2, filename="DSCN0002.JPG", day="2026-01-02", write_backup=False)
        resp = await client.post("/api/photos/zip", json={"ids": [p2]})
        _assert_cn_error(resp, 404, "备份原图均不存在")
        resp = await client.post("/api/photos/zip", json={"ids": [p2, p1]})
        assert resp.status_code == 200, resp.text
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            assert zf.namelist() == ["2026-01-01/DSCN0001.JPG"]

        # 非 active（墓碑）记录即便原图仍在也不得打包
        await _add_photo(app, tmp_path, pid=p3, filename="DSCN0003.JPG", day="2026-01-03", status="deleted")
        resp = await client.post("/api/photos/zip", json={"ids": [p3]})
        _assert_cn_error(resp, 404, "备份原图均不存在")


# ---------------------------------------------------------------------------
# 10. DELETE /api/photos：无 body / {} / ids=[] / null / 重复 / 不存在 / delete_backup
# ---------------------------------------------------------------------------


async def _scenario_delete_no_body(tmp_path: Path) -> None:
    p1, p2 = "a" * 20, "b" * 20
    async with _api(tmp_path) as (app, client, env):
        # 空列表时无 body：200 空统计
        resp = await client.delete("/api/photos")
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "removed": [], "backups_deleted": 0, "backups_missing": 0, "kept_backups": 0, "failed": [],
        }
        r1 = await _add_photo(app, tmp_path, pid=p1, filename="DSCN0001.JPG")
        r2 = await _add_photo(app, tmp_path, pid=p2, filename="DSCN0002.JPG")
        resp = await client.delete("/api/photos")  # 无 body、无 Content-Type → ids=None 清空全部 active
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["removed"] == [p1, p2] and body["backups_deleted"] == 0
        assert body["kept_backups"] == 2 and body["backups_missing"] == 0 and body["failed"] == []
        # 默认保留硬盘原图，仅删缩略图并写墓碑
        for rec in (r1, r2):
            assert Path(rec["backup_path"]).is_file()
            assert not (env["data_dir"] / "thumbs" / f"{rec['id']}.jpg").exists()
        assert (await client.get("/api/photos")).json() == {"photos": []}
        hist = json.loads((env["data_dir"] / "synced_history.json").read_text(encoding="utf-8"))
        assert hist["items"][p1]["status"] == "cache_removed" and hist["items"][p2]["status"] == "cache_removed"
        for pid in (p1, p2):
            _assert_cn_error(await client.get(f"/api/photos/{pid}/thumb"), 404)


async def _scenario_delete_empty_object_and_null_ids(tmp_path: Path) -> None:
    async with _api(tmp_path / "empty") as (app, client, env):
        await _add_photo(app, tmp_path / "empty", pid="a" * 20)
        resp = await client.request("DELETE", "/api/photos", json={})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["removed"] == ["a" * 20] and body["kept_backups"] == 1
        assert (await client.get("/api/photos")).json() == {"photos": []}
    async with _api(tmp_path / "nullcase") as (app, client, env):
        await _add_photo(app, tmp_path / "nullcase", pid="b" * 20)
        resp = await client.request("DELETE", "/api/photos", json={"ids": None})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["removed"] == ["b" * 20] and body["kept_backups"] == 1
        hist = json.loads((env["data_dir"] / "synced_history.json").read_text(encoding="utf-8"))
        assert hist["items"]["b" * 20]["status"] == "cache_removed"


async def _scenario_delete_empty_ids_and_duplicates(tmp_path: Path) -> None:
    pid = "a" * 20
    async with _api(tmp_path) as (app, client, env):
        rec = await _add_photo(app, tmp_path, pid=pid)
        hist_path = env["data_dir"] / "synced_history.json"
        raw_hist0 = hist_path.read_text(encoding="utf-8")
        # ids=[]：完全 no-op，不落盘、不动文件
        resp = await client.request("DELETE", "/api/photos", json={"ids": []})
        assert resp.status_code == 200, resp.text
        assert resp.json() == {
            "removed": [], "backups_deleted": 0, "backups_missing": 0, "kept_backups": 0, "failed": [],
        }
        assert hist_path.read_text(encoding="utf-8") == raw_hist0
        assert Path(rec["backup_path"]).is_file()
        assert (env["data_dir"] / "thumbs" / f"{pid}.jpg").is_file()
        assert len((await client.get("/api/photos")).json()["photos"]) == 1

        # 重复 + 不存在：去重保序、未知 id 忽略
        resp = await client.request("DELETE", "/api/photos", json={"ids": [pid, pid, "missing-id"]})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["removed"] == [pid] and body["kept_backups"] == 1
        assert Path(rec["backup_path"]).is_file()
        # 再次删除已移除 / 不存在 id：幂等空结果
        resp = await client.request("DELETE", "/api/photos", json={"ids": [pid, "missing-id"]})
        assert resp.status_code == 200 and resp.json()["removed"] == []


async def _scenario_delete_backup_modes(tmp_path: Path) -> None:
    async with _api(tmp_path / "keep") as (app, client, env):
        rec = await _add_photo(app, tmp_path / "keep", pid="a" * 20)
        resp = await client.request("DELETE", "/api/photos", json={"ids": ["a" * 20]})  # delete_backup 缺省 = False
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["removed"] == ["a" * 20] and body["kept_backups"] == 1
        assert body["backups_deleted"] == 0 and body["backups_missing"] == 0 and body["failed"] == []
        assert Path(rec["backup_path"]).is_file()
        assert not (env["data_dir"] / "thumbs" / f"{'a' * 20}.jpg").exists()
        hist = json.loads((env["data_dir"] / "synced_history.json").read_text(encoding="utf-8"))
        assert hist["items"]["a" * 20]["status"] == "cache_removed"

    async with _api(tmp_path / "purge") as (app, client, env):
        pid = "b" * 20
        rec = await _add_photo(app, tmp_path / "purge", pid=pid)
        backup = Path(rec["backup_path"])
        assert backup.is_file()
        resp = await client.request("DELETE", "/api/photos", json={"ids": [pid], "delete_backup": True})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["removed"] == [pid] and body["backups_deleted"] == 1
        assert body["backups_missing"] == 0 and body["kept_backups"] == 0 and body["failed"] == []
        assert not backup.exists()
        assert not (env["data_dir"] / "thumbs" / f"{pid}.jpg").exists()
        hist = json.loads((env["data_dir"] / "synced_history.json").read_text(encoding="utf-8"))
        assert hist["items"][pid]["status"] == "deleted"
        for ep in ("file", "download"):
            _assert_cn_error(await client.get(f"/api/photos/{pid}/{ep}"), 404)


async def _scenario_delete_type_errors(tmp_path: Path) -> None:
    pid = "a" * 20
    async with _api(tmp_path) as (app, client, env):
        rec = await _add_photo(app, tmp_path, pid=pid)
        hist_path = env["data_dir"] / "synced_history.json"
        raw_hist = hist_path.read_text(encoding="utf-8")
        bad_payloads = [
            ({"ids": [pid], "delete_backup": []}, "delete_backup"),
            ({"ids": [pid], "delete_backup": {}}, "delete_backup"),
            ({"ids": [pid], "delete_backup": "notabool"}, "delete_backup"),
            ({"ids": [pid], "delete_backup": 1.5}, "delete_backup"),
            ({"ids": [1]}, "ids"),
            ({"ids": "abc"}, "ids"),
            ({"ids": [None]}, "ids"),
        ]
        for payload, field in bad_payloads:
            resp = await client.request("DELETE", "/api/photos", json=payload)
            _assert_cn_error(resp, 422, "请求参数格式不正确", field)
        resp = await client.request("DELETE", "/api/photos", content=b"{oops", headers=JSON_CT)
        assert _assert_cn_error(resp, 422) == "请求体不是合法的 JSON 格式"
        resp = await client.request("DELETE", "/api/photos", json=[])
        _assert_cn_error(resp, 422, "请求参数格式不正确")
        # 失败请求不得产生任何删除副作用
        assert hist_path.read_text(encoding="utf-8") == raw_hist
        assert Path(rec["backup_path"]).is_file()
        assert (env["data_dir"] / "thumbs" / f"{pid}.jpg").is_file()
        assert len((await client.get("/api/photos")).json()["photos"]) == 1


# ---------------------------------------------------------------------------
# 11. 未知路径 404 / 方法不允许 405 / 非法 JSON body / 持久化重启
# ---------------------------------------------------------------------------


async def _scenario_unknown_paths_and_405(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        for path in ("/api/nope", "/api/unknown/deeper/path", "/unknown.html", "/api", "/api/photos/x/thumb/extra"):
            resp = await client.get(path)
            assert resp.status_code == 404, (path, resp.status_code, resp.text)
            assert resp.headers.get("content-type", "").startswith("application/json"), (path, resp.headers)
            assert resp.json() == {"detail": "请求的资源不存在"}, (path, resp.text)
        for method, path in (
            ("POST", "/api/health"),
            ("PUT", "/api/health"),
            ("DELETE", "/api/config"),
            ("PATCH", "/api/config"),
            ("PUT", "/api/photos"),
            ("PATCH", "/api/photos"),
            ("POST", f"/api/photos/{'a' * 20}/thumb"),
            ("GET", "/api/camera/reconnect"),
        ):
            resp = await client.request(method, path)
            assert resp.status_code == 405, (method, path, resp.status_code, resp.text)
            assert resp.headers.get("content-type", "").startswith("application/json"), (method, path, resp.headers)
            assert resp.json() == {"detail": "请求方法不被允许"}, (method, path, resp.text)
            assert resp.headers.get("allow"), (method, path, "405 响应缺少 Allow 头")


async def _scenario_invalid_json_bodies(tmp_path: Path) -> None:
    async with _api(tmp_path) as (app, client, env):
        raw0 = _disk_config(env["data_dir"])
        cfg0 = await _get_cfg(client)
        for method, path in (
            ("PUT", "/api/config"),
            ("POST", "/api/photos/zip"),
            ("DELETE", "/api/photos"),
        ):
            resp = await client.request(method, path, content=b'{"ids": [', headers=JSON_CT)
            detail = _assert_cn_error(resp, 422)
            assert detail == "请求体不是合法的 JSON 格式", (method, path, detail)
        await _assert_config_unchanged(client, env["data_dir"], raw0, cfg0)
        assert (await client.get("/api/photos")).json() == {"photos": []}


async def _scenario_config_persists_across_restart(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    new_backup = tmp_path / "persisted-backup"
    async with _api(tmp_path) as (app, client, env):
        resp = await client.put(
            "/api/config",
            json={"camera_ip": "127.0.0.2", "camera_port": "15740", "backup_dir": str(new_backup)},
        )
        assert resp.status_code == 200, resp.text
        saved = resp.json()
        assert saved["camera_ip"] == "127.0.0.2" and saved["camera_port"] == 15740
        disk = json.loads(_disk_config(data_dir))
        guid = disk["client_guid"]
        assert disk["camera_ip"] == "127.0.0.2" and disk["camera_port"] == 15740
        assert type(disk["camera_port"]) is int and disk["backup_dir"] == str(new_backup)

    # 同一 data_dir 重新 create_app：从 config.json 恢复，GUID 不变
    app2 = create_app(data_dir)
    app2.state.config_store.app_root = tmp_path
    client2 = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app2, raise_app_exceptions=False),
        base_url=BASE_URL,
        trust_env=False,
        timeout=10.0,
    )
    try:
        async with app2.router.lifespan_context(app2):
            resp = await client2.get("/api/config")
            assert resp.status_code == 200
            assert resp.json() == saved
            assert json.loads(_disk_config(data_dir))["client_guid"] == guid
    finally:
        await app2.state.service.stop()
        await client2.aclose()


# ---------------------------------------------------------------------------
# pytest 入口（同步函数；每个用例独立事件循环与临时目录）
# ---------------------------------------------------------------------------


def test_static_and_basic_endpoints(tmp_path: Path) -> None:
    _run(_scenario_static_and_basic(tmp_path))


def test_put_config_invalid_ip_rejected(tmp_path: Path) -> None:
    _run(_scenario_invalid_ip(tmp_path))


def test_put_config_valid_hosts_and_partial_updates(tmp_path: Path) -> None:
    _run(_scenario_valid_hosts_and_partial_updates(tmp_path))


def test_put_config_port_validation(tmp_path: Path) -> None:
    _run(_scenario_port_validation(tmp_path))


def test_put_config_empty_unknown_null_fields(tmp_path: Path) -> None:
    _run(_scenario_empty_unknown_null_fields(tmp_path))


def test_put_config_backup_dir_validation(tmp_path: Path) -> None:
    _run(_scenario_backup_dir_validation(tmp_path))


def test_put_config_invalid_json_and_types(tmp_path: Path) -> None:
    _run(_scenario_invalid_json_and_types(tmp_path))


def test_put_config_fractional_port_rejected(tmp_path: Path) -> None:
    """BUG-1 回归：小数端口返回 400 中文校验错误且配置不变。"""
    _run(_scenario_fractional_port_rejected(tmp_path))


def test_put_config_infinite_port_returns_400_not_500(tmp_path: Path) -> None:
    """BUG-2 回归：1e309 / ±Infinity 端口返回 400 中文校验错误而非 500。"""
    _run(_scenario_infinite_port_rejected(tmp_path))


def test_photo_endpoints_missing_and_traversal(tmp_path: Path) -> None:
    _run(_scenario_photo_missing_and_traversal(tmp_path))


def test_photo_endpoints_serve_files(tmp_path: Path) -> None:
    _run(_scenario_photo_serve_files(tmp_path))


def test_photo_endpoints_tampered_and_missing_files(tmp_path: Path) -> None:
    _run(_scenario_photo_tampered_and_missing_files(tmp_path))


def test_zip_validation(tmp_path: Path) -> None:
    _run(_scenario_zip_validation(tmp_path))


def test_zip_valid_dedup_and_content(tmp_path: Path) -> None:
    _run(_scenario_zip_valid_dedup(tmp_path))


def test_delete_without_body_clears_all_keeps_backups(tmp_path: Path) -> None:
    _run(_scenario_delete_no_body(tmp_path))


def test_delete_empty_object_and_null_ids(tmp_path: Path) -> None:
    _run(_scenario_delete_empty_object_and_null_ids(tmp_path))


def test_delete_empty_ids_is_noop_and_duplicates(tmp_path: Path) -> None:
    _run(_scenario_delete_empty_ids_and_duplicates(tmp_path))


def test_delete_backup_default_and_true(tmp_path: Path) -> None:
    _run(_scenario_delete_backup_modes(tmp_path))


def test_delete_backup_type_errors(tmp_path: Path) -> None:
    _run(_scenario_delete_type_errors(tmp_path))


def test_unknown_paths_and_method_not_allowed(tmp_path: Path) -> None:
    _run(_scenario_unknown_paths_and_405(tmp_path))


def test_invalid_json_bodies(tmp_path: Path) -> None:
    _run(_scenario_invalid_json_bodies(tmp_path))


def test_config_persists_across_app_restart(tmp_path: Path) -> None:
    _run(_scenario_config_persists_across_restart(tmp_path))



