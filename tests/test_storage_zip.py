"""storage.py（配置/历史/缩略图/文件名）与 zip_stream.py（流式 ZIP）单元测试。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_storage_zip.py -q -p no:cacheprovider

约定：
  * 全部读写都在 pytest ``tmp_path`` 内；ConfigStore 显式传 ``app_root=tmp_path``，
    不触碰项目目录与 C 盘；涉及的相对路径用例还会 monkeypatch.chdir(tmp_path)。
  * 环境未安装 pytest-asyncio，异步接口统一用 ``asyncio.run`` 驱动，每个用例只建一个事件循环。
  * 文件末尾「历史缺陷回归」一节保留曾复现过的缺陷用例；相关实现均已修复，现全部通过。
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import re
import struct
import sys
import time
import zipfile
import zlib
from pathlib import Path

import pytest
from PIL import Image

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import storage  # noqa: E402
import zip_stream  # noqa: E402
from storage import (  # noqa: E402
    DEFAULT_CONFIG,
    ConfigError,
    ConfigStore,
    HistoryStore,
    sanitize_filename,
    unique_destination,
)
from zip_stream import stream_zip  # noqa: E402

HEX32_RE = re.compile(r"^[0-9a-f]{32}$")
CHUNK = zip_stream.CHUNK_SIZE
assert CHUNK == 256 * 1024


# ---------------------------------------------------------------------------
# 通用辅助
# ---------------------------------------------------------------------------

def _write_config(data_dir: Path, payload) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False)
    (data_dir / "config.json").write_text(text, encoding="utf-8")


def _read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def _new_history(tmp_path: Path, name: str = "data") -> tuple[ConfigStore, HistoryStore]:
    store = ConfigStore(tmp_path / name, app_root=tmp_path)
    return store, HistoryStore(store)


def _make_record(
    photo_id: str,
    *,
    capture_time: str = "2026-01-01T10:00:00",
    added_at: str = "2026-01-01T10:00:01+00:00",
    status: str | None = "active",
    backup_path: str = "",
    thumb: str | None = None,
    filename: str | None = None,
    **extra,
) -> dict:
    rec = {
        "id": photo_id,
        "filename": filename if filename is not None else f"{photo_id}.JPG",
        "capture_time": capture_time,
        "capture_raw": "20260101T100000",
        "size": 1234,
        "width": 640,
        "height": 480,
        "backup_path": backup_path,
        "thumb": thumb,
        "source": "history",
        "added_at": added_at,
    }
    if status is not None:
        rec["status"] = status
    rec.update(extra)
    return rec


def _photo_assets(
    tmp_path: Path,
    hist: HistoryStore,
    photo_id: str,
    *,
    data: bytes = b"original-image-bytes",
    with_backup: bool = True,
    with_thumb: bool = True,
    **record_kwargs,
) -> tuple[dict, Path | None, Path | None]:
    """在 tmp_path 生成一条 active 记录所需的原图与缩略图文件（不写入 history）。"""
    backup: Path | None = None
    if with_backup:
        backup = tmp_path / "backup" / f"{photo_id}.jpg"
        backup.parent.mkdir(parents=True, exist_ok=True)
        backup.write_bytes(data)
    thumb_file: Path | None = None
    thumb_name: str | None = None
    if with_thumb:
        thumb_name = f"{photo_id}.jpg"
        thumb_file = hist.thumbs_dir / thumb_name
        thumb_file.parent.mkdir(parents=True, exist_ok=True)
        thumb_file.write_bytes(b"thumb-" + photo_id.encode("utf-8"))
    rec = _make_record(
        photo_id,
        backup_path=str(backup) if backup is not None else "",
        thumb=thumb_name,
        **record_kwargs,
    )
    return rec, backup, thumb_file


def _add_all(hist: HistoryStore, records: list[dict]) -> None:
    async def scenario():
        for rec in records:
            await hist.add(rec)

    asyncio.run(scenario())


# ===========================================================================
# 一、ConfigStore：默认配置 / GUID / 公开对象 / 合法更新
# ===========================================================================

def test_config_defaults_and_first_load_persists(tmp_path):
    data_dir = tmp_path / "data"
    assert not data_dir.exists()

    store = ConfigStore(data_dir, app_root=tmp_path)

    pub = store.public_config()
    assert pub == {
        "camera_ip": "192.168.1.1",
        "camera_port": 15740,
        "backup_dir": "./backup",
        "backup_dir_resolved": str((tmp_path / "backup").resolve()),
    }
    assert "client_guid" not in pub
    assert store.camera_target() == ("192.168.1.1", 15740)
    assert store.backup_root() == (tmp_path / "backup").resolve()
    # 只解析路径，不在首次加载时创建备份目录
    assert not (tmp_path / "backup").exists()

    assert data_dir.is_dir()
    assert store.thumbs_dir == data_dir / "thumbs" and store.thumbs_dir.is_dir()

    saved = _read_json(data_dir / "config.json")
    assert saved["camera_ip"] == DEFAULT_CONFIG["camera_ip"]
    assert saved["camera_port"] == DEFAULT_CONFIG["camera_port"]
    assert saved["backup_dir"] == DEFAULT_CONFIG["backup_dir"]
    guid = saved["client_guid"]
    assert isinstance(guid, str) and HEX32_RE.match(guid), guid
    assert len(store.client_guid_bytes()) == 16
    assert store.client_guid_bytes() == bytes.fromhex(guid)


def test_guid_32hex_persists_across_restarts_and_normalizes_case(tmp_path):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    guid = _read_json(data_dir / "config.json")["client_guid"]
    assert HEX32_RE.match(guid)
    raw_first = (data_dir / "config.json").read_bytes()

    # 第二次加载复用同一 GUID，且不重写文件
    reloaded = ConfigStore(data_dir, app_root=tmp_path)
    assert reloaded.client_guid_bytes() == store.client_guid_bytes() == bytes.fromhex(guid)
    assert (data_dir / "config.json").read_bytes() == raw_first

    # 大写合法 hex 被规范化为小写并持久化，而不是重新生成
    d2 = tmp_path / "data_upper"
    _write_config(d2, {
        "camera_ip": "10.0.0.9",
        "camera_port": 1234,
        "backup_dir": "./mybackup",
        "client_guid": "00112233445566778899AABBCCDDEEFF",
    })
    upper_store = ConfigStore(d2, app_root=tmp_path)
    assert upper_store.client_guid_bytes() == bytes.fromhex("00112233445566778899aabbccddeeff")
    rewritten = _read_json(d2 / "config.json")
    assert rewritten["client_guid"] == "00112233445566778899aabbccddeeff"
    assert upper_store.camera_target() == ("10.0.0.9", 1234)
    assert upper_store.public_config()["backup_dir_resolved"] == str((tmp_path / "mybackup").resolve())


@pytest.mark.parametrize(
    "bad_guid",
    ["", "short", "z" * 32, "00112233445566778899aabbccddee", "00112233445566778899aabbccddeeff0", 12345, None],
    ids=["empty", "short", "nonhex32", "30hex", "33hex", "int", "null"],
)
def test_invalid_guid_regenerated_as_32hex(tmp_path, bad_guid):
    data_dir = tmp_path / "data"
    _write_config(data_dir, {
        "camera_ip": "10.1.2.3",
        "camera_port": 15740,
        "backup_dir": "./backup",
        "client_guid": bad_guid,
    })
    store = ConfigStore(data_dir, app_root=tmp_path)
    saved = _read_json(data_dir / "config.json")
    guid = saved["client_guid"]
    assert isinstance(guid, str) and HEX32_RE.match(guid), saved
    assert len(store.client_guid_bytes()) == 16
    assert store.client_guid_bytes() == bytes.fromhex(guid)
    assert store.camera_target() == ("10.1.2.3", 15740)


def test_public_config_resolved_paths(tmp_path, monkeypatch):
    # 把 cwd 切到 tmp_path，确保即便实现误按 cwd 解析相对路径也不会写进项目根目录
    monkeypatch.chdir(tmp_path)
    app_root = tmp_path / "app"
    store = ConfigStore(tmp_path / "data", app_root=app_root)

    pub = store.public_config()
    assert pub["backup_dir"] == "./backup"
    assert pub["backup_dir_resolved"] == str((app_root / "backup").resolve())
    assert Path(pub["backup_dir_resolved"]).is_absolute()
    # 默认路径按 app_root 解析，而不是 data_dir 或 cwd
    assert store.backup_root() == (app_root / "backup").resolve()

    async def scenario():
        rel = await store.update(backup_dir="nested/rel_backup")
        assert rel["backup_dir"] == "nested/rel_backup"
        assert rel["backup_dir_resolved"] == str((app_root / "nested/rel_backup").resolve())
        assert (app_root / "nested/rel_backup").is_dir()

        abs_dir = tmp_path / "absolute_backup"
        upd = await store.update(backup_dir=str(abs_dir))
        assert upd["backup_dir"] == str(abs_dir)
        assert upd["backup_dir_resolved"] == str(abs_dir.resolve())
        assert abs_dir.is_dir()
        assert store.backup_root() == abs_dir.resolve()

    asyncio.run(scenario())


def test_valid_update_persists_and_reloads(tmp_path):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    guid_before = _read_json(data_dir / "config.json")["client_guid"]
    new_dir = tmp_path / "我的备份" / "2026"

    async def scenario():
        updated = await store.update(
            camera_ip="192.168.50.7", camera_port=12345, backup_dir=str(new_dir)
        )
        assert updated["camera_ip"] == "192.168.50.7"
        assert updated["camera_port"] == 12345
        assert updated["backup_dir"] == str(new_dir)
        assert updated["backup_dir_resolved"] == str(new_dir.resolve())
        assert new_dir.is_dir()
        assert store.camera_target() == ("192.168.50.7", 12345)
        assert store.backup_root() == new_dir.resolve()

        # 单字段更新：其余字段保持；主机名允许；首尾空白被规范化
        partial = await store.update(camera_ip="  camera.local  ")
        assert partial["camera_ip"] == "camera.local"
        assert partial["camera_port"] == 12345
        assert partial["backup_dir"] == str(new_dir)

        # 全 None：无变化
        assert await store.update() == partial

        # 合法边界：最长主机名 253、端口 1/65535
        assert (await store.update(camera_ip="a" * 253))["camera_ip"] == "a" * 253
        assert (await store.update(camera_ip="cam-01.local"))["camera_ip"] == "cam-01.local"
        assert (await store.update(camera_port=1))["camera_port"] == 1
        assert (await store.update(camera_port=65535))["camera_port"] == 65535
        assert (await store.update(camera_port="15740"))["camera_port"] == 15740
        await store.update(camera_ip="camera.local")

    asyncio.run(scenario())

    disk = _read_json(data_dir / "config.json")
    assert disk["camera_ip"] == "camera.local"
    assert disk["camera_port"] == 15740
    assert disk["backup_dir"] == str(new_dir)
    assert disk["client_guid"] == guid_before

    reloaded = ConfigStore(data_dir, app_root=tmp_path)
    assert reloaded.public_config() == store.public_config()
    assert reloaded.client_guid_bytes() == store.client_guid_bytes()
    assert reloaded.camera_target() == ("camera.local", 15740)


@pytest.mark.parametrize(
    "bad_ip",
    [
        "",
        "   ",
        "http://192.168.1.1",
        "https://cam.local",
        "192.168.1.1:15740",
        "192.168.1.1/path",
        "cam\\share",
        "bad host",
        "-leading.example",
        "trailing-",
        "主机.local",
        "192.168.1.1\x00x",
        "a" * 254,
    ],
    ids=[
        "empty", "spaces", "scheme-http", "scheme-https", "with-port", "with-path",
        "backslash", "space-inner", "leading-hyphen", "trailing-hyphen", "non-ascii",
        "nul", "too-long-254",
    ],
)
def test_invalid_ip_rejected_without_changing_config(tmp_path, bad_ip):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    before_pub = store.public_config()
    before_raw = (data_dir / "config.json").read_bytes()

    async def scenario():
        with pytest.raises(ConfigError) as exc_info:
            await store.update(camera_ip=bad_ip)
        assert str(exc_info.value)
        # 混合更新：非法 IP + 合法端口/备份目录，整体失败且不留副作用
        with pytest.raises(ConfigError):
            await store.update(
                camera_ip=bad_ip, camera_port=23456, backup_dir=str(tmp_path / "newdump")
            )

    asyncio.run(scenario())
    assert store.public_config() == before_pub
    assert (data_dir / "config.json").read_bytes() == before_raw
    assert not (tmp_path / "newdump").exists()


@pytest.mark.parametrize(
    "bad_port",
    [0, -1, 65536, 99999, "abc", "", "12.5", True, False, [], {}, 1.5e300],
    ids=[
        "zero", "negative", "too-big", "way-too-big", "alpha", "empty-str",
        "decimal-str", "true", "false", "list", "dict", "huge-float",
    ],
)
def test_invalid_port_rejected_without_changing_config(tmp_path, bad_port):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    before_pub = store.public_config()
    before_raw = (data_dir / "config.json").read_bytes()

    async def scenario():
        with pytest.raises(ConfigError) as exc_info:
            await store.update(camera_port=bad_port)
        assert str(exc_info.value)
        # 混合更新：合法 IP + 非法端口，整体失败（IP 也不能被写入）
        with pytest.raises(ConfigError):
            await store.update(camera_ip="10.9.8.7", camera_port=bad_port)

    asyncio.run(scenario())
    assert store.public_config() == before_pub
    assert (data_dir / "config.json").read_bytes() == before_raw


def test_invalid_backup_dir_rejected_without_changing_config(tmp_path):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    before_pub = store.public_config()
    before_raw = (data_dir / "config.json").read_bytes()

    a_file = tmp_path / "not_a_dir.txt"
    a_file.write_bytes(b"keep-me")
    blocker = tmp_path / "blocker_file"
    blocker.write_bytes(b"x")
    child_of_file = blocker / "sub"

    async def scenario():
        # 空 / 空白 / 指向已存在的文件 / 父路径是文件
        for bad in ["", "   ", str(a_file), str(child_of_file)]:
            with pytest.raises(ConfigError):
                await store.update(backup_dir=bad)
        # 混合更新：合法 IP + 非法备份目录，整体失败
        with pytest.raises(ConfigError):
            await store.update(camera_ip="10.5.5.5", backup_dir="")

    asyncio.run(scenario())
    assert store.public_config() == before_pub
    assert (data_dir / "config.json").read_bytes() == before_raw
    assert a_file.is_file() and a_file.read_bytes() == b"keep-me"
    assert blocker.is_file()


@pytest.mark.parametrize(
    "payload",
    ["{not valid json", "", "[]", '"just a string"', "null", "123"],
    ids=["truncated-object", "empty-file", "array", "string", "null", "number"],
)
def test_corrupt_config_json_recovers_defaults_and_rewrites(tmp_path, payload):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "config.json").write_text(payload, encoding="utf-8")

    store = ConfigStore(data_dir, app_root=tmp_path)

    pub = store.public_config()
    assert pub["camera_ip"] == DEFAULT_CONFIG["camera_ip"]
    assert pub["camera_port"] == DEFAULT_CONFIG["camera_port"]
    assert pub["backup_dir"] == DEFAULT_CONFIG["backup_dir"]
    assert pub["backup_dir_resolved"] == str((tmp_path / "backup").resolve())

    # 损坏文件被合法 JSON 覆盖，GUID 已重建
    saved = _read_json(data_dir / "config.json")
    assert isinstance(saved, dict)
    assert saved["camera_ip"] == DEFAULT_CONFIG["camera_ip"]
    assert saved["camera_port"] == DEFAULT_CONFIG["camera_port"]
    assert HEX32_RE.match(saved["client_guid"])
    assert len(store.client_guid_bytes()) == 16


def test_config_load_sanitizes_invalid_field_values(tmp_path):
    d1 = tmp_path / "data1"
    _write_config(d1, {
        "camera_ip": "   ",
        "camera_port": 70000,
        "backup_dir": "",
        "client_guid": "bad",
    })
    store = ConfigStore(d1, app_root=tmp_path)
    pub = store.public_config()
    assert pub["camera_ip"] == DEFAULT_CONFIG["camera_ip"]
    assert pub["camera_port"] == DEFAULT_CONFIG["camera_port"]
    assert pub["backup_dir"] == DEFAULT_CONFIG["backup_dir"]

    # 合法字段保留并规范化（首尾空白、端口字符串）
    d2 = tmp_path / "data2"
    _write_config(d2, {
        "camera_ip": " 10.0.0.8 ",
        "camera_port": "1234",
        "backup_dir": " ./bk ",
        "client_guid": "0123456789abcdef0123456789abcdef",
    })
    store2 = ConfigStore(d2, app_root=tmp_path)
    assert store2.public_config()["camera_ip"] == "10.0.0.8"
    assert store2.public_config()["camera_port"] == 1234
    assert store2.public_config()["backup_dir"] == "./bk"
    assert store2.client_guid_bytes() == bytes.fromhex("0123456789abcdef0123456789abcdef")


def test_concurrent_updates_to_different_fields_all_survive(tmp_path):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    guid_before = _read_json(data_dir / "config.json")["client_guid"]
    target_dir = tmp_path / "concurrent_backup"

    async def scenario():
        await asyncio.gather(
            store.update(camera_ip="10.20.30.40"),
            store.update(camera_port=18080),
            store.update(backup_dir=str(target_dir)),
        )

    asyncio.run(scenario())

    pub = store.public_config()
    assert pub["camera_ip"] == "10.20.30.40"
    assert pub["camera_port"] == 18080
    assert pub["backup_dir"] == str(target_dir)
    assert pub["backup_dir_resolved"] == str(target_dir.resolve())
    assert target_dir.is_dir()

    disk = _read_json(data_dir / "config.json")
    assert disk["camera_ip"] == "10.20.30.40"
    assert disk["camera_port"] == 18080
    assert disk["backup_dir"] == str(target_dir)
    assert disk["client_guid"] == guid_before

    reloaded = ConfigStore(data_dir, app_root=tmp_path)
    assert reloaded.public_config() == pub
    assert reloaded.client_guid_bytes() == store.client_guid_bytes()


def test_concurrent_full_updates_never_tear_state(tmp_path):
    data_dir = tmp_path / "data"
    store = ConfigStore(data_dir, app_root=tmp_path)
    combos = [(f"10.0.0.{i}", 16000 + i, tmp_path / f"backup_{i}") for i in range(1, 13)]

    async def scenario():
        results = await asyncio.gather(*(
            store.update(camera_ip=ip, camera_port=port, backup_dir=str(bdir))
            for ip, port, bdir in combos
        ))
        assert len(results) == len(combos)

    asyncio.run(scenario())

    pub = store.public_config()
    matched = [c for c in combos if c[0] == pub["camera_ip"]]
    assert len(matched) == 1, pub
    ip, port, bdir = matched[0]
    # 最终状态必须完整属于同一次 update，不能混入其它任务的字段
    assert pub["camera_port"] == port
    assert pub["backup_dir"] == str(bdir)
    assert pub["backup_dir_resolved"] == str(bdir.resolve())
    for _, _, combo_dir in combos:
        assert combo_dir.is_dir()

    disk = _read_json(data_dir / "config.json")
    assert disk["camera_ip"] == ip
    assert disk["camera_port"] == port
    assert disk["backup_dir"] == str(bdir)
    assert [p.name for p in data_dir.iterdir() if ".tmp-" in p.name] == []


# ===========================================================================
# 二、HistoryStore：去重键 / 持久化 / 公开对象 / 排序过滤
# ===========================================================================

def test_make_id_stable_and_matches_spec_formula():
    expected = hashlib.sha256(b"dscn0001.jpg|123456|20260101T120000").hexdigest()[:20]
    pid = HistoryStore.make_id("DSCN0001.JPG", 123456, "20260101T120000")

    assert pid == expected
    assert re.fullmatch(r"[0-9a-f]{20}", pid)
    # 稳定：重复调用一致，文件名大小写不敏感
    assert HistoryStore.make_id("DSCN0001.JPG", 123456, "20260101T120000") == pid
    assert HistoryStore.make_id("dscn0001.jpg", 123456, "20260101T120000") == pid
    # 三个分量任一变化 -> 不同 id
    assert HistoryStore.make_id("DSCN0002.JPG", 123456, "20260101T120000") != pid
    assert HistoryStore.make_id("DSCN0001.JPG", 123457, "20260101T120000") != pid
    assert HistoryStore.make_id("DSCN0001.JPG", 123456, "20260101T120001") != pid
    # 空值健壮
    assert re.fullmatch(r"[0-9a-f]{20}", HistoryStore.make_id("", 0, None))


def test_add_and_reload_roundtrip(tmp_path):
    store, hist = _new_history(tmp_path)
    backup = tmp_path / "原图" / "DSCN0001.JPG"
    backup.parent.mkdir(parents=True)
    backup.write_bytes(b"jpeg")
    rec = _make_record(
        "a1b2c3d4e5f60718293a",
        filename="DSCN0001.JPG",
        capture_time="2026-12-31T18:30:05",
        added_at="2027-01-01T10:00:00+00:00",
        source="live",
        size=4321,
        width=3840,
        height=2160,
        backup_path=str(backup),
        thumb="a1b2c3d4e5f60718293a.jpg",
        handle=7,
        format_code=0x3801,
    )
    _add_all(hist, [rec])

    assert hist.has(rec["id"]) is True
    assert hist.has("missing") is False
    assert hist.get("missing") is None
    got = hist.get(rec["id"])
    assert got == rec and got is not rec  # 返回副本
    got["filename"] = "tampered"
    assert hist.get(rec["id"])["filename"] == "DSCN0001.JPG"
    assert hist.all_items() == [rec]

    raw_text = hist.history_path.read_text(encoding="utf-8")
    assert "DSCN0001.JPG" in raw_text and "原图" in raw_text  # UTF-8 未转义
    payload = json.loads(raw_text)
    assert payload["version"] == 1
    assert payload["items"][rec["id"]] == rec

    # 追加第二条后 reload：去重键与记录跨重启保持一致
    rec2 = _make_record("ffffffffffffffffffff", filename="DSCN0002.JPG", capture_time="2026-12-31T19:00:00")
    _add_all(hist, [rec2])
    reloaded = HistoryStore(store)
    assert reloaded.has(rec["id"]) and reloaded.has(rec2["id"])
    assert reloaded.get(rec["id"]) == rec
    assert reloaded.get(rec2["id"]) == rec2
    assert {r["id"] for r in reloaded.all_items()} == {rec["id"], rec2["id"]}
    assert [p["id"] for p in reloaded.list_active_public()] == [rec2["id"], rec["id"]]
    assert [p.name for p in store.data_dir.iterdir() if ".tmp-" in p.name] == []


def test_add_rolls_back_in_memory_state_on_save_failure(tmp_path, monkeypatch):
    _, hist = _new_history(tmp_path)
    rec = _make_record("pid_rollback")

    def boom(path, data):
        raise OSError("disk full (simulated)")

    monkeypatch.setattr(storage, "atomic_write_json", boom)

    async def scenario():
        with pytest.raises(OSError):
            await hist.add(rec)

    asyncio.run(scenario())
    assert hist.has("pid_rollback") is False
    assert hist.all_items() == []
    assert not hist.history_path.exists()


def test_public_photo_fields_and_has_thumb(tmp_path):
    _, hist = _new_history(tmp_path)
    rec = _make_record(
        "abc123",
        filename="DSCN0001.JPG",
        capture_time="2026-12-31T18:30:05",
        added_at="2027-01-01T10:00:00.123456+00:00",
        source="history",
        size=1234567,
        width=3840,
        height=2160,
        backup_path=r"D:\Photos\2026-12-31\DSCN0001.JPG",
        thumb="abc123.jpg",
        capture_raw="20261231T183005",
        handle=9,
    )

    # 缩略图文件尚不存在
    photo = hist.public_photo(rec)
    assert photo == {
        "id": "abc123",
        "filename": "DSCN0001.JPG",
        "capture_time": "2026-12-31T18:30:05",
        "size": 1234567,
        "width": 3840,
        "height": 2160,
        "backup_path": r"D:\Photos\2026-12-31\DSCN0001.JPG",
        "source": "history",
        "added_at": "2027-01-01T10:00:00.123456+00:00",
        "has_thumb": False,
        "thumb_url": "/api/photos/abc123/thumb",
        "preview_url": "/api/photos/abc123/file",
        "download_url": "/api/photos/abc123/download",
    }
    for hidden in ("capture_raw", "handle", "status", "format_code"):
        assert hidden not in photo

    thumb = hist.thumbs_dir / "abc123.jpg"
    thumb.write_bytes(b"jpeg-thumb")
    assert hist.public_photo(rec)["has_thumb"] is True
    thumb.unlink()
    assert hist.public_photo(rec)["has_thumb"] is False

    # thumb 为空 / None -> False
    assert hist.public_photo({**rec, "thumb": None})["has_thumb"] is False
    assert hist.public_photo({**rec, "thumb": ""})["has_thumb"] is False

    # thumb 指向目录而不是文件 -> False
    (hist.thumbs_dir / "dirthumb.jpg").mkdir()
    assert hist.public_photo({**rec, "thumb": "dirthumb.jpg"})["has_thumb"] is False

    # 最小记录：缺失字段给出安全默认值
    minimal = hist.public_photo({"id": "only-id"})
    assert minimal["id"] == "only-id"
    assert minimal["filename"] == "" and minimal["capture_time"] == ""
    assert minimal["size"] == 0 and minimal["width"] == 0 and minimal["height"] == 0
    assert minimal["backup_path"] == "" and minimal["source"] == "history"
    assert minimal["added_at"] == "" and minimal["has_thumb"] is False
    assert minimal["thumb_url"] == "/api/photos/only-id/thumb"
    assert minimal["preview_url"] == "/api/photos/only-id/file"
    assert minimal["download_url"] == "/api/photos/only-id/download"


def test_list_active_public_filters_and_sorts(tmp_path):
    store, hist = _new_history(tmp_path)
    records = [
        _make_record("id_old", capture_time="2026-01-01T08:00:00", added_at="2026-01-01T08:00:01+00:00"),
        _make_record("id_mid", capture_time="2026-01-02T12:00:00", added_at="2026-01-02T12:00:01+00:00"),
        _make_record("id_new_a", capture_time="2026-01-03T09:00:00", added_at="2026-01-03T09:00:01+00:00"),
        _make_record("id_new_b", capture_time="2026-01-03T09:00:00", added_at="2026-01-03T10:00:00+00:00"),
        _make_record("id_cache_removed", capture_time="2026-01-04T00:00:00", status="cache_removed"),
        _make_record("id_deleted", capture_time="2026-01-05T00:00:00", status="deleted"),
        _make_record("id_no_status", capture_time="2026-01-06T00:00:00", status=None),
        {"id": "id_no_capture", "filename": "x.jpg", "added_at": "2025-12-31T00:00:00+00:00", "status": "active"},
    ]
    _add_all(hist, records)

    expected = ["id_new_b", "id_new_a", "id_mid", "id_old", "id_no_capture"]
    photos = hist.list_active_public()
    assert [p["id"] for p in photos] == expected
    # capture_time 缺失排最后；非 active（cache_removed/deleted/无 status）全部被过滤
    assert {p["id"] for p in photos} == {"id_old", "id_mid", "id_new_a", "id_new_b", "id_no_capture"}

    # reload 后过滤与倒序不变
    reloaded = HistoryStore(store)
    assert [p["id"] for p in reloaded.list_active_public()] == expected


def test_corrupt_history_json_backed_up_and_recovers_empty(tmp_path):
    store, hist = _new_history(tmp_path)
    _add_all(hist, [_make_record("keep_me")])
    hist.history_path.write_text("{broken json", encoding="utf-8")

    recovered = HistoryStore(store)
    assert recovered.all_items() == []
    assert recovered.has("keep_me") is False
    assert recovered.list_active_public() == []

    corrupt_backups = sorted(store.data_dir.glob("synced_history.corrupt-*.json"))
    assert len(corrupt_backups) == 1
    assert corrupt_backups[0].read_text(encoding="utf-8") == "{broken json"
    assert not hist.history_path.exists()

    # 恢复后可继续写入并 reload
    _add_all(recovered, [_make_record("after_recover")])
    assert HistoryStore(store).has("after_recover") is True

    # items 不是对象同样按损坏处理
    store2, hist2 = _new_history(tmp_path, name="data2")
    hist2.history_path.write_text('{"version": 1, "items": []}', encoding="utf-8")
    recovered2 = HistoryStore(store2)
    assert recovered2.all_items() == []
    assert list(store2.data_dir.glob("synced_history.corrupt-*.json"))


# ===========================================================================
# 三、generate_thumbnail：JPEG / EXIF Orientation / PNG-RGBA / 损坏文件 / 640 上限
# ===========================================================================

def test_generate_thumbnail_jpeg_resizes_and_returns_original_dims(tmp_path):
    _, hist = _new_history(tmp_path)
    src = tmp_path / "big.jpg"
    Image.new("RGB", (1280, 960), (90, 140, 200)).save(src, "JPEG", quality=90)

    result = asyncio.run(hist.generate_thumbnail(src, "pid_jpeg"))

    assert result == ("pid_jpeg.jpg", 1280, 960)
    thumb = hist.thumbs_dir / "pid_jpeg.jpg"
    assert thumb.is_file()
    with Image.open(thumb) as im:
        assert im.format == "JPEG"
        assert im.mode == "RGB"
        assert im.size == (640, 480)
        assert max(im.size) <= 640
    # 原子写入完成，无 .tmp-* 残留
    assert sorted(p.name for p in hist.thumbs_dir.iterdir()) == ["pid_jpeg.jpg"]


@pytest.mark.parametrize(
    "size, expected_thumb",
    [
        ((640, 480), (640, 480)),    # 恰好 640：不缩放
        ((641, 481), (640, 480)),    # 刚超过 640：最长边缩到 640
        ((320, 200), (320, 200)),    # 小图不放大
        ((2000, 100), (640, 32)),    # 超宽
        ((600, 1000), (384, 640)),   # 竖图
        ((1000, 1000), (640, 640)),  # 正方形
    ],
    ids=["exact-640", "just-over", "small-no-upscale", "ultra-wide", "portrait", "square"],
)
def test_generate_thumbnail_max_edge_640_and_aspect(tmp_path, size, expected_thumb):
    _, hist = _new_history(tmp_path)
    src = tmp_path / "img.jpg"
    Image.new("RGB", size, (10, 120, 30)).save(src, "JPEG", quality=85)

    thumb_name, w, h = asyncio.run(hist.generate_thumbnail(src, "pid_bound"))

    assert (thumb_name, w, h) == ("pid_bound.jpg", size[0], size[1])
    with Image.open(hist.thumbs_dir / thumb_name) as im:
        assert im.format == "JPEG"
        assert max(im.size) <= 640
        assert im.size == expected_thumb


def test_generate_thumbnail_exif_orientation_6_rotates_and_reports_display_size(tmp_path):
    _, hist = _new_history(tmp_path)
    src = tmp_path / "orient6.jpg"
    # 存储像素：左半红、右半蓝；Orientation=6 表示显示时需顺时针旋转 90° -> 上半红、下半蓝
    im = Image.new("RGB", (800, 600), (220, 30, 30))
    im.paste((30, 30, 220), (400, 0, 800, 600))
    exif = Image.Exif()
    exif[0x0112] = 6
    im.save(src, "JPEG", exif=exif, quality=95)
    with Image.open(src) as raw:
        assert raw.getexif().get(0x0112) == 6
        assert raw.size == (800, 600)

    thumb_name, w, h = asyncio.run(hist.generate_thumbnail(src, "pid_exif6"))

    # 返回“旋转后”的显示宽高（600x800），而不是存储宽高
    assert (thumb_name, w, h) == ("pid_exif6.jpg", 600, 800)
    with Image.open(hist.thumbs_dir / thumb_name) as thumb:
        assert thumb.format == "JPEG" and thumb.mode == "RGB"
        assert thumb.size == (480, 640)
        assert max(thumb.size) <= 640
        top = thumb.getpixel((240, 100))
        bottom = thumb.getpixel((240, 540))
    assert top[0] > 160 and top[2] < 90, top
    assert bottom[2] > 160 and bottom[0] < 90, bottom


def test_generate_thumbnail_png_rgba_flattened_on_white(tmp_path):
    _, hist = _new_history(tmp_path)
    src = tmp_path / "alpha.png"
    rgba = Image.new("RGBA", (800, 600), (0, 0, 0, 0))  # 左半完全透明
    rgba.paste((200, 30, 30, 255), (400, 0, 800, 600))  # 右半不透明红
    rgba.save(src, "PNG")

    thumb_name, w, h = asyncio.run(hist.generate_thumbnail(src, "pid_rgba"))

    assert (thumb_name, w, h) == ("pid_rgba.jpg", 800, 600)
    with Image.open(hist.thumbs_dir / thumb_name) as thumb:
        assert thumb.format == "JPEG" and thumb.mode == "RGB"
        assert thumb.size == (640, 480)
        assert max(thumb.size) <= 640
        left = thumb.getpixel((30, 240))
        right = thumb.getpixel((600, 240))
    assert all(c >= 235 for c in left), left      # 透明区域铺白底而非黑底
    assert right[0] > 160 and right[1] < 90 and right[2] < 90, right


def test_generate_thumbnail_palette_and_grayscale_alpha_png(tmp_path):
    _, hist = _new_history(tmp_path)
    # P 模式 + transparency 索引（索引 0 透明）
    pal = Image.new("P", (100, 80), 0)
    pal.putpalette([0, 0, 0, 200, 30, 30] + [0] * (768 - 6))
    pal_path = tmp_path / "pal.png"
    pal.save(pal_path, "PNG", transparency=0)
    name, w, h = asyncio.run(hist.generate_thumbnail(pal_path, "pid_pal"))
    assert (name, w, h) == ("pid_pal.jpg", 100, 80)
    with Image.open(hist.thumbs_dir / name) as im:
        assert im.format == "JPEG" and im.mode == "RGB" and im.size == (100, 80)
        assert all(c >= 235 for c in im.getpixel((5, 5)))

    # LA 模式（灰度 + alpha），完全透明区域同样铺白
    la = Image.new("LA", (120, 90), (0, 0))
    la_path = tmp_path / "la.png"
    la.save(la_path, "PNG")
    name2, w2, h2 = asyncio.run(hist.generate_thumbnail(la_path, "pid_la"))
    assert (name2, w2, h2) == ("pid_la.jpg", 120, 90)
    with Image.open(hist.thumbs_dir / name2) as im:
        assert im.format == "JPEG" and im.mode == "RGB" and im.size == (120, 90)
        assert all(c >= 235 for c in im.getpixel((5, 5)))


def test_generate_thumbnail_corrupt_or_missing_source_returns_none(tmp_path):
    _, hist = _new_history(tmp_path)
    garbage = tmp_path / "garbage.jpg"
    garbage.write_bytes(b"this is definitely not an image")
    empty = tmp_path / "empty.jpg"
    empty.write_bytes(b"")
    fake_png = tmp_path / "fake.png"
    fake_png.write_bytes(b"\x89PNG\r\n\x1a\n" + b"garbage" * 5)
    full = tmp_path / "full.jpg"
    Image.new("RGB", (800, 600), (1, 2, 3)).save(full, "JPEG")
    truncated = tmp_path / "truncated.jpg"
    truncated.write_bytes(full.read_bytes()[:20])  # 只有 SOI/APP0，读不出尺寸
    missing = tmp_path / "missing.jpg"

    async def scenario():
        return {
            "garbage": await hist.generate_thumbnail(garbage, "pid_garbage"),
            "empty": await hist.generate_thumbnail(empty, "pid_empty"),
            "fake_png": await hist.generate_thumbnail(fake_png, "pid_fake_png"),
            "truncated": await hist.generate_thumbnail(truncated, "pid_truncated"),
            "missing": await hist.generate_thumbnail(missing, "pid_missing"),
        }

    results = asyncio.run(scenario())
    for key, value in results.items():
        assert value == (None, None, None), (key, value)
    # 失败不留下缩略图或临时文件
    assert list(hist.thumbs_dir.iterdir()) == []


# ===========================================================================
# 四、remove_photos：墓碑语义 / 两种删除模式 / 幂等 / reload
# ===========================================================================

def test_remove_photos_empty_ids_is_noop(tmp_path):
    _, hist = _new_history(tmp_path)
    r1, b1, t1 = _photo_assets(tmp_path, hist, "pid_empty_a")
    r2, b2, t2 = _photo_assets(tmp_path, hist, "pid_empty_b")
    _add_all(hist, [r1, r2])
    before_raw = hist.history_path.read_bytes()

    result = asyncio.run(hist.remove_photos([], delete_backup=True))

    assert result == {
        "removed": [],
        "backups_deleted": 0,
        "backups_missing": 0,
        "kept_backups": 0,
        "failed": [],
    }
    assert b1.is_file() and b2.is_file() and t1.is_file() and t2.is_file()
    assert hist.get(r1["id"])["status"] == "active"
    assert hist.get(r2["id"])["status"] == "active"
    assert len(hist.list_active_public()) == 2
    assert hist.history_path.read_bytes() == before_raw  # 未触发落盘


def test_remove_photos_cache_only_preserves_original_and_marks_tombstone(tmp_path):
    store, hist = _new_history(tmp_path)
    r1, b1, t1 = _photo_assets(tmp_path, hist, "pid_cache_1", data=b"original-one")
    r2, b2, t2 = _photo_assets(tmp_path, hist, "pid_cache_2", data=b"original-two")
    _add_all(hist, [r1, r2])

    result = asyncio.run(hist.remove_photos([r1["id"]], delete_backup=False))

    assert result["removed"] == [r1["id"]]
    assert result["backups_deleted"] == 0
    assert result["backups_missing"] == 0
    assert result["kept_backups"] == 1
    assert result["failed"] == []

    # 原图保留且内容未变；缩略图被删；另一张完全不受影响
    assert b1.is_file() and b1.read_bytes() == b"original-one"
    assert not t1.exists()
    assert b2.is_file() and t2.is_file()
    assert hist.get(r2["id"])["status"] == "active"

    # 墓碑：记录仍在（阻断重连重新下载），状态 cache_removed，不出现在 active 列表
    assert hist.has(r1["id"]) is True
    rec = hist.get(r1["id"])
    assert rec["status"] == "cache_removed"
    assert rec.get("status_changed_at")
    assert [p["id"] for p in hist.list_active_public()] == [r2["id"]]

    disk = _read_json(hist.history_path)
    assert disk["items"][r1["id"]]["status"] == "cache_removed"
    assert disk["items"][r1["id"]]["status_changed_at"] == rec["status_changed_at"]

    # reload 后墓碑与状态仍在
    reloaded = HistoryStore(store)
    assert reloaded.has(r1["id"]) is True
    assert reloaded.get(r1["id"])["status"] == "cache_removed"
    assert [p["id"] for p in reloaded.list_active_public()] == [r2["id"]]
    assert reloaded.public_photo(reloaded.get(r1["id"]))["has_thumb"] is False


def test_remove_photos_delete_backup_deletes_original_and_marks_deleted(tmp_path):
    store, hist = _new_history(tmp_path)
    r1, b1, t1 = _photo_assets(tmp_path, hist, "pid_del_1", data=b"to-delete")
    r2, b2, t2 = _photo_assets(tmp_path, hist, "pid_del_2", data=b"keep")
    _add_all(hist, [r1, r2])

    result = asyncio.run(hist.remove_photos([r1["id"]], delete_backup=True))

    assert result["removed"] == [r1["id"]]
    assert result["backups_deleted"] == 1
    assert result["backups_missing"] == 0
    assert result["kept_backups"] == 0
    assert result["failed"] == []
    assert not b1.exists()
    assert not t1.exists()
    assert b2.is_file() and t2.is_file()
    assert hist.get(r2["id"])["status"] == "active"

    assert hist.has(r1["id"]) is True  # 墓碑保留
    assert hist.get(r1["id"])["status"] == "deleted"
    assert [p["id"] for p in hist.list_active_public()] == [r2["id"]]

    disk = _read_json(hist.history_path)
    assert set(disk["items"]) == {r1["id"], r2["id"]}
    assert disk["items"][r1["id"]]["status"] == "deleted"

    reloaded = HistoryStore(store)
    assert reloaded.has(r1["id"]) is True
    assert reloaded.get(r1["id"])["status"] == "deleted"
    assert [p["id"] for p in reloaded.list_active_public()] == [r2["id"]]


def test_remove_photos_delete_backup_missing_original_is_not_error(tmp_path):
    _, hist = _new_history(tmp_path)
    r1, _b1, t1 = _photo_assets(tmp_path, hist, "pid_miss_1", with_backup=False)
    r1["backup_path"] = str(tmp_path / "ghost" / "not_here.jpg")  # 路径非空但文件不存在
    r2, _b2, t2 = _photo_assets(tmp_path, hist, "pid_miss_2", with_backup=False)
    r2["backup_path"] = "   "  # 空白路径也按缺失处理
    _add_all(hist, [r1, r2])

    result = asyncio.run(hist.remove_photos([r1["id"], r2["id"]], delete_backup=True))

    assert result["removed"] == [r1["id"], r2["id"]]
    assert result["backups_deleted"] == 0
    assert result["backups_missing"] == 2
    assert result["kept_backups"] == 0
    assert result["failed"] == []
    assert not t1.exists() and not t2.exists()
    assert hist.get(r1["id"])["status"] == "deleted"
    assert hist.get(r2["id"])["status"] == "deleted"
    assert hist.list_active_public() == []
    assert hist.has(r1["id"]) and hist.has(r2["id"])


def test_remove_photos_ids_none_removes_all_active_only(tmp_path):
    store, hist = _new_history(tmp_path)
    r1, b1, t1 = _photo_assets(tmp_path, hist, "pid_all_1")
    r2, b2, t2 = _photo_assets(tmp_path, hist, "pid_all_2")
    r3, b3, t3 = _photo_assets(tmp_path, hist, "pid_all_3_removed", status="cache_removed")
    r4, b4, t4 = _photo_assets(tmp_path, hist, "pid_all_4_deleted", status="deleted")
    r5, _b5, t5 = _photo_assets(tmp_path, hist, "pid_all_5_missing", with_backup=False)
    _add_all(hist, [r1, r2, r3, r4, r5])

    result = asyncio.run(hist.remove_photos(None, delete_backup=True))

    assert result["removed"] == [r1["id"], r2["id"], r5["id"]]
    assert result["backups_deleted"] == 2
    assert result["backups_missing"] == 1
    assert result["kept_backups"] == 0
    assert result["failed"] == []
    assert not b1.exists() and not b2.exists()
    assert not t1.exists() and not t2.exists() and not t5.exists()
    for pid in (r1["id"], r2["id"], r5["id"]):
        assert hist.get(pid)["status"] == "deleted"

    # 已有墓碑（非 active）不被重复处理：原图 / 缩略图 / 状态保持原样
    assert hist.get(r3["id"])["status"] == "cache_removed"
    assert b3.is_file() and t3.is_file()
    assert hist.get(r4["id"])["status"] == "deleted"
    assert b4.is_file() and t4.is_file()
    assert hist.list_active_public() == []

    reloaded = HistoryStore(store)
    assert reloaded.has(r1["id"]) and reloaded.has(r3["id"]) and reloaded.has(r4["id"])
    assert reloaded.list_active_public() == []


def test_remove_photos_idempotent_unknown_and_duplicate_ids(tmp_path):
    _, hist = _new_history(tmp_path)
    r1, b1, t1 = _photo_assets(tmp_path, hist, "pid_idem_1")
    _add_all(hist, [r1])

    async def scenario():
        first = await hist.remove_photos([r1["id"], r1["id"], "no-such-id"], delete_backup=False)
        first_at = hist.get(r1["id"])["status_changed_at"]
        second_same = await hist.remove_photos([r1["id"]], delete_backup=False)
        second_del = await hist.remove_photos([r1["id"]], delete_backup=True)
        return first, first_at, second_same, second_del

    first, first_at, second_same, second_del = asyncio.run(scenario())

    assert first["removed"] == [r1["id"]]  # 重复 id 只处理一次，未知 id 忽略
    assert first["kept_backups"] == 1
    assert not t1.exists()
    empty = {
        "removed": [],
        "backups_deleted": 0,
        "backups_missing": 0,
        "kept_backups": 0,
        "failed": [],
    }
    assert second_same == empty
    assert second_del == empty
    # 幂等：状态与时间戳不变；已 cache_removed 的墓碑不会被第二次 delete_backup 删原图
    rec = hist.get(r1["id"])
    assert rec["status"] == "cache_removed"
    assert rec["status_changed_at"] == first_at
    assert b1.is_file()
    assert hist.has(r1["id"]) is True
    assert hist.list_active_public() == []

    # 已 deleted 的 id 再次调用同样幂等
    r2, b2, t2 = _photo_assets(tmp_path, hist, "pid_idem_2")
    _add_all(hist, [r2])

    async def scenario2():
        a = await hist.remove_photos([r2["id"]], delete_backup=True)
        b = await hist.remove_photos([r2["id"]], delete_backup=True)
        return a, b

    a, b = asyncio.run(scenario2())
    assert a["removed"] == [r2["id"]] and a["backups_deleted"] == 1
    assert b == empty
    assert not b2.exists() and not t2.exists()
    assert hist.get(r2["id"])["status"] == "deleted"


def test_remove_photos_tolerates_missing_thumb(tmp_path):
    _, hist = _new_history(tmp_path)
    r1, b1, _t1 = _photo_assets(tmp_path, hist, "pid_nothumb", with_thumb=False)
    _add_all(hist, [r1])

    result = asyncio.run(hist.remove_photos([r1["id"]], delete_backup=False))

    assert result["removed"] == [r1["id"]]
    assert result["kept_backups"] == 1
    assert b1.is_file()
    assert hist.get(r1["id"])["status"] == "cache_removed"


def test_remove_photos_backup_unlink_failure_keeps_record_active(tmp_path):
    _, hist = _new_history(tmp_path)
    r1, _b1, t1 = _photo_assets(tmp_path, hist, "pid_fail", with_backup=False)
    # 放在备份根目录内部的同名目录：通过备份根校验，但 unlink() 对目录抛 OSError
    dir_backup = tmp_path / "backup" / "backup_is_dir"
    dir_backup.mkdir(parents=True)
    r1["backup_path"] = str(dir_backup)  # 指向目录：exists() 为真但 unlink() 抛 OSError
    _add_all(hist, [r1])

    result = asyncio.run(hist.remove_photos([r1["id"]], delete_backup=True))

    assert result["removed"] == []
    assert result["backups_deleted"] == 0
    assert result["failed"] and result["failed"][0]["id"] == r1["id"]
    assert result["failed"][0]["error"]
    # 假删除防护：记录保持 active，缩略图未删，仍在 active 列表中
    assert hist.get(r1["id"])["status"] == "active"
    assert t1.is_file()
    assert [p["id"] for p in hist.list_active_public()] == [r1["id"]]
    assert dir_backup.is_dir()


# ===========================================================================
# 五、sanitize_filename / unique_destination
# ===========================================================================

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("../../etc/passwd", "passwd"),
        ("..\\..\\secret\\x.jpg", "x.jpg"),
        ("C:\\Users\\victim\\photo.jpg", "photo.jpg"),
        ("C:/Users/victim/photo.jpg", "photo.jpg"),
        ("/etc/passwd", "passwd"),
        ("a/b/../c.jpg", "c.jpg"),
        ("a/..\\b.jpg", "b.jpg"),
        ("folder/sub/", "photo.jpg"),
        ("..", "photo.jpg"),
        ("../..", "photo.jpg"),
        (".", "photo.jpg"),
        ("", "photo.jpg"),
        ("   ", "photo.jpg"),
        (None, "photo.jpg"),
    ],
    ids=[
        "unix-traversal", "win-traversal", "win-abs", "unix-abs", "root-abs",
        "dotdot-mid", "mixed-sep-dotdot", "trailing-slash", "dotdot", "dotdot-slash",
        "dot", "empty", "spaces", "none",
    ],
)
def test_sanitize_filename_strips_traversal_to_single_component(raw, expected):
    out = sanitize_filename(raw)
    assert out == expected
    assert Path(out).name == out  # 单层文件名
    assert "/" not in out and "\\" not in out
    assert out not in {".", ".."}


def test_sanitize_filename_custom_fallback():
    assert sanitize_filename("..", fallback="fallback.png") == "fallback.png"
    assert sanitize_filename("dir/", fallback="赞.jpg") == "赞.jpg"
    assert sanitize_filename("", fallback="x.jpg") == "x.jpg"


@pytest.mark.parametrize(
    "raw, expected",
    [
        ('a<b>c:d"e|f?g*h.jpg', "a_b_c_d_e_f_g_h.jpg"),
        ("a\x00b\tc\nd.jpg", "a_b_c_d.jpg"),
        ("C:evil.jpg", "C_evil.jpg"),
        ("photo. . ", "photo"),
        ("name... ", "name"),
        ("  spaced.jpg  ", "spaced.jpg"),
        ("DSCN0001.JPG", "DSCN0001.JPG"),
        ("照片 2026.jpg", "照片 2026.jpg"),
        ("a.b.c.jpg", "a.b.c.jpg"),
    ],
    ids=[
        "all-illegal", "control-chars", "drive-colon", "trailing-dot-space",
        "trailing-dots", "trim-spaces", "plain", "unicode", "multi-dot",
    ],
)
def test_sanitize_filename_replaces_illegal_chars_and_trims(raw, expected):
    out = sanitize_filename(raw)
    assert out == expected
    assert not any(ch in '<>:"/\\|?*' or ord(ch) < 32 for ch in out)
    assert not out.endswith((" ", "."))


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("CON", "_CON"),
        ("con.jpg", "_con.jpg"),
        ("Con.jpg", "_Con.jpg"),
        ("CON.txt", "_CON.txt"),
        ("con.", "_con"),
        ("PRN.txt", "_PRN.txt"),
        ("AUX", "_AUX"),
        ("NUL", "_NUL"),
        ("NUL.tar.gz", "_NUL.tar.gz"),
        ("COM1", "_COM1"),
        ("COM1.jpg", "_COM1.jpg"),
        ("COM9.png", "_COM9.png"),
        ("LPT1", "_LPT1"),
        ("LPT9.txt", "_LPT9.txt"),
        ("COM0.jpg", "COM0.jpg"),
        ("LPT0.jpg", "LPT0.jpg"),
        ("console.jpg", "console.jpg"),
        ("CON_1.jpg", "CON_1.jpg"),
    ],
    ids=[
        "con", "con-ext", "con-mixedcase", "con-txt", "con-dot", "prn", "aux",
        "nul", "nul-multiext", "com1", "com1-ext", "com9-ext", "lpt1",
        "lpt9-ext", "com0-allowed", "lpt0-allowed", "console-allowed", "con_1-allowed",
    ],
)
def test_sanitize_filename_prefixes_windows_reserved_names(raw, expected):
    assert sanitize_filename(raw) == expected


def test_sanitize_filename_truncates_to_180_chars():
    exact = "c" * 176 + ".jpg"
    assert len(exact) == 180
    assert sanitize_filename(exact) == exact

    over = "c" * 177 + ".jpg"
    out = sanitize_filename(over)
    assert len(out) == 180
    assert out == "c" * 176 + ".jpg"

    no_ext = sanitize_filename("a" * 300)
    assert no_ext == "a" * 180

    # 超长后缀截到 16 字符（含点）
    long_ext = sanitize_filename("b" * 200 + "." + "x" * 50)
    assert len(long_ext) == 180
    assert long_ext == "b" * 164 + "." + "x" * 15

    # 多扩展名：保留最后一个扩展名，只截断主名
    multi = sanitize_filename("d" * 100 + "." + "e" * 100 + ".png")
    assert len(multi) == 180
    assert multi.endswith(".png") and multi.startswith("d" * 100 + ".")

    # Unicode 按字符数截断
    uni_short = "照" * 100 + ".jpg"
    assert sanitize_filename(uni_short) == uni_short
    uni_long = sanitize_filename("照" * 200 + ".jpg")
    assert len(uni_long) == 180 and uni_long.endswith(".jpg")
    assert uni_long == "照" * 176 + ".jpg"

    for result in (out, no_ext, long_ext, multi, uni_long):
        assert len(result) <= 180
        assert not result.endswith((" ", "."))


def test_unique_destination_appends_suffix_and_never_overwrites(tmp_path):
    d = tmp_path / "dest"
    d.mkdir()

    first = unique_destination(d, "DSCN0001.JPG")
    assert first == d / "DSCN0001.JPG"
    assert not first.exists()  # 只计算目标路径，不创建文件

    (d / "DSCN0001.JPG").write_bytes(b"orig")
    assert unique_destination(d, "DSCN0001.JPG") == d / "DSCN0001_1.JPG"

    (d / "DSCN0001_1.JPG").write_bytes(b"one")
    assert unique_destination(d, "DSCN0001.JPG") == d / "DSCN0001_2.JPG"

    (d / "DSCN0001_2.JPG").write_bytes(b"two")
    assert unique_destination(d, "DSCN0001.JPG") == d / "DSCN0001_3.JPG"
    assert (d / "DSCN0001.JPG").read_bytes() == b"orig"
    assert (d / "DSCN0001_1.JPG").read_bytes() == b"one"

    # 多扩展名：_N 插在最后一个扩展名前
    (d / "a.tar.gz").write_bytes(b"1")
    assert unique_destination(d, "a.tar.gz") == d / "a.tar_1.gz"
    (d / "a.tar_1.gz").write_bytes(b"2")
    assert unique_destination(d, "a.tar.gz") == d / "a.tar_2.gz"

    # 无扩展名
    (d / "photo").write_bytes(b"1")
    assert unique_destination(d, "photo") == d / "photo_1"

    # 取最小可用编号：即使 _2 已存在，_1 空闲时仍返回 _1
    (d / "gap.jpg").write_bytes(b"1")
    (d / "gap_2.jpg").write_bytes(b"2")
    assert unique_destination(d, "gap.jpg") == d / "gap_1.jpg"

    # 同名目录也算已占用
    (d / "isdir.jpg").mkdir()
    assert unique_destination(d, "isdir.jpg") == d / "isdir_1.jpg"


# ===========================================================================
# 六、stream_zip：ZIP_STORED + Data Descriptor 流式输出
# ===========================================================================

def _pattern(n: int, seed: int = 0) -> bytes:
    base = bytes((i + seed) & 0xFF for i in range(256))
    return (base * (n // 256 + 1))[:n]


def _assert_zip_bytes(blob: bytes, expected: dict[str, bytes]) -> list[zipfile.ZipInfo]:
    with zipfile.ZipFile(io.BytesIO(blob)) as zf:
        assert zf.testzip() is None
        assert zf.namelist() == list(expected)
        for name, data in expected.items():
            assert zf.read(name) == data
        return zf.infolist()


def test_stream_zip_empty_entries():
    gen = stream_zip([])
    assert iter(gen) is gen
    chunks = list(gen)
    assert len(chunks) == 1 and len(chunks[0]) == 22  # 只有 EOCD
    blob = chunks[0]
    assert blob[:4] == b"PK\x05\x06"
    eocd = struct.unpack("<IHHHHIIH", blob)
    assert eocd == (0x06054B50, 0, 0, 0, 0, 0, 0, 0)
    with zipfile.ZipFile(io.BytesIO(blob)) as zf:
        assert zf.namelist() == []
        assert zf.infolist() == []
        assert zf.testzip() is None


def test_stream_zip_zero_byte_file(tmp_path):
    src = tmp_path / "empty.bin"
    src.write_bytes(b"")
    name = "2026-01-01/empty.bin"

    chunks = list(stream_zip([(name, src, 1700000000.0)]))

    header_len = 30 + len(name.encode("utf-8"))
    assert chunks[0][:4] == b"PK\x03\x04" and len(chunks[0]) == header_len
    # 0 字节文件没有数据块，紧跟 16 字节 Data Descriptor
    assert len(chunks) == 3
    descriptor = chunks[1]
    assert len(descriptor) == 16 and descriptor[:4] == b"PK\x07\x08"
    assert struct.unpack("<IIII", descriptor) == (0x08074B50, 0, 0, 0)
    assert chunks[2][:4] == b"PK\x01\x02"
    blob = b"".join(chunks)

    infos = _assert_zip_bytes(blob, {name: b""})
    assert infos[0].file_size == 0
    assert infos[0].compress_size == 0
    assert infos[0].CRC == 0
    assert infos[0].compress_type == zipfile.ZIP_STORED


@pytest.mark.parametrize(
    "size, expected_chunk_lens",
    [
        (CHUNK - 1, [CHUNK - 1]),
        (CHUNK, [CHUNK]),
        (CHUNK + 1, [CHUNK, 1]),
        (2 * CHUNK + 123, [CHUNK, CHUNK, 123]),
    ],
    ids=["chunk-1", "chunk-exact", "chunk+1", "two-chunks-plus-tail"],
)
def test_stream_zip_chunk_boundaries_256kib(tmp_path, size, expected_chunk_lens):
    src = tmp_path / f"f_{size}.bin"
    data = _pattern(size, seed=size % 251)
    src.write_bytes(data)
    name = "dir/boundary.bin"

    chunks = list(stream_zip([(name, src, 1700000000.0)]))

    name_len = len(name.encode("utf-8"))
    assert chunks[0][:4] == b"PK\x03\x04" and len(chunks[0]) == 30 + name_len
    descriptor = chunks[-2]
    central = chunks[-1]
    data_chunks = chunks[1:-2]

    assert [len(c) for c in data_chunks] == expected_chunk_lens
    assert all(len(c) <= CHUNK for c in data_chunks)
    assert b"".join(data_chunks) == data
    assert len(descriptor) == 16 and descriptor[:4] == b"PK\x07\x08"
    crc = zlib.crc32(data) & 0xFFFFFFFF
    assert struct.unpack("<IIII", descriptor) == (0x08074B50, crc, size, size)
    assert central[:4] == b"PK\x01\x02"

    infos = _assert_zip_bytes(b"".join(chunks), {name: data})
    assert infos[0].file_size == size
    assert infos[0].CRC == crc


def test_stream_zip_utf8_chinese_and_emoji_names(tmp_path):
    names = [
        "2026-01-01/中文照片.jpg",
        "相册/测试🎉📷.JPG",
        "日本語/ファイル名.txt",
        "mixed/中文 abc 😀 (1).bin",
    ]
    entries = []
    expected = {}
    for i, name in enumerate(names):
        p = tmp_path / f"u{i}.bin"
        data = (f"content-{i}-".encode("utf-8") * (i + 1)) + bytes([i])
        p.write_bytes(data)
        entries.append((name, p, 1700000000.0))
        expected[name] = data

    blob = b"".join(stream_zip(entries))
    infos = _assert_zip_bytes(blob, expected)
    assert len(infos) == len(names)
    for info in infos:
        assert info.flag_bits == 0x0808  # bit3 Data Descriptor + bit11 UTF-8
        assert info.flag_bits & 0x0800

    # 本地文件头：UTF-8 原始文件名 + crc/大小占位 0
    first_name_bytes = names[0].encode("utf-8")
    assert blob[30:30 + len(first_name_bytes)] == first_name_bytes
    sig, ver, flags, method, _t, _d, crc0, csize0, usize0, nlen, elen = struct.unpack_from(
        "<IHHHHHIIIHH", blob, 0
    )
    assert (sig, ver, flags, method) == (0x04034B50, 20, 0x0808, 0)
    assert (crc0, csize0, usize0) == (0, 0, 0)
    assert (nlen, elen) == (len(first_name_bytes), 0)


def test_stream_zip_multifile_bytes_identical_and_central_directory(tmp_path):
    files = [
        ("2026-01-01/说明.txt", "中文内容 line1\nline2\n".encode("utf-8") * 20, 1700000000.0),
        ("2026-01-01/DSCN0001.JPG", _pattern(300 * 1024, 1), 1717200000.0),
        ("2026-01-02/one.bin", b"\x00", 1717200001.0),
        ("2026-01-02/empty.dat", b"", 1717200002.0),
        ("2026-01-03/中文😀.png", _pattern(700 * 1024 + 5, 7), 1717200003.0),
    ]
    entries = []
    expected = {}
    for i, (name, data, mtime) in enumerate(files):
        p = tmp_path / f"multi_{i}.bin"
        p.write_bytes(data)
        entries.append((name, p, mtime))
        expected[name] = data

    chunks = list(stream_zip(entries))
    blob = b"".join(chunks)

    infos = _assert_zip_bytes(blob, expected)
    assert [info.filename for info in infos] == [f[0] for f in files]
    for info, (name, data, mtime) in zip(infos, files):
        assert info.compress_type == zipfile.ZIP_STORED
        assert info.create_system == 0
        assert info.extract_version == 20
        assert info.flag_bits == 0x0808
        assert info.file_size == len(data)
        assert info.compress_size == len(data)
        assert info.CRC == zlib.crc32(data) & 0xFFFFFFFF
        assert info.external_attr & 0x20
        tm = time.localtime(mtime)
        assert info.date_time == (
            tm.tm_year, tm.tm_mon, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec - tm.tm_sec % 2,
        )

    # 每个本地文件头都位于中央目录记录的位置，且 crc/大小写 0
    assert infos[0].header_offset == 0
    for info in infos:
        off = info.header_offset
        local = struct.unpack_from("<IHHHHHIIIHH", blob, off)
        sig, ver, flags, method, _t, _d, crc0, csize0, usize0, nlen, elen = local
        assert (sig, ver, flags, method) == (0x04034B50, 20, 0x0808, 0)
        assert (crc0, csize0, usize0, elen) == (0, 0, 0, 0)
        assert nlen == len(info.filename.encode("utf-8"))
        assert blob[off + 30:off + 30 + nlen] == info.filename.encode("utf-8")

    # EOCD 字段自洽
    eocd = blob[-22:]
    sig, disk, cd_disk, n_disk, n_total, cd_size, cd_off, comment_len = struct.unpack("<IHHHHIIH", eocd)
    assert (sig, disk, cd_disk, n_disk, n_total, comment_len) == (0x06054B50, 0, 0, len(files), len(files), 0)
    assert cd_off + cd_size + 22 == len(blob)
    assert max(len(c) for c in chunks) <= CHUNK


def test_stream_zip_mtime_dos_time_conversion(tmp_path):
    src = tmp_path / "m.txt"
    src.write_bytes(b"mtime")

    def date_time_for(mtime):
        blob = b"".join(stream_zip([("m.txt", src, mtime)]))
        with zipfile.ZipFile(io.BytesIO(blob)) as zf:
            return zf.infolist()[0].date_time

    fixed = time.mktime((2024, 5, 6, 7, 8, 10, 0, 0, -1))
    assert date_time_for(fixed) == (2024, 5, 6, 7, 8, 10)
    # DOS 时间精度 2 秒：奇数秒向下取偶
    assert date_time_for(fixed + 1) == (2024, 5, 6, 7, 8, 10)
    # 早于 1980 的时间戳钳制到 1980-01-01 00:00:00
    assert date_time_for(0) == (1980, 1, 1, 0, 0, 0)
    assert date_time_for(-12345) == (1980, 1, 1, 0, 0, 0)
    # 晚于 2107 钳制到 DOS 上限
    assert date_time_for(7258118400.0) == (2107, 12, 31, 23, 59, 58)
    assert date_time_for(float("inf")) == (2107, 12, 31, 23, 59, 58)
    # None / NaN 回退当前本地时间
    now = time.localtime()
    for mtime in (None, float("nan")):
        dt = date_time_for(mtime)
        assert dt[:5] == (now.tm_year, now.tm_mon, now.tm_mday, now.tm_hour, now.tm_min)


@pytest.mark.parametrize(
    "bad_name",
    [
        "",
        "/abs/evil.jpg",
        "\\abs\\evil.jpg",
        "../evil.jpg",
        "..\\evil.jpg",
        "a/../b.jpg",
        "a\\..\\b.jpg",
        "..",
        "a/..",
        "C:evil.jpg",
        "C:/evil.jpg",
        "C:\\evil.jpg",
        "a\x00b.jpg",
        "é" * 40000,
    ],
    ids=[
        "empty", "unix-abs", "win-abs", "unix-dotdot", "win-dotdot", "mid-dotdot",
        "win-mid-dotdot", "dotdot-only", "trailing-dotdot", "drive-relative",
        "drive-unix", "drive-win", "nul-byte", "too-long-utf8",
    ],
)
def test_stream_zip_invalid_paths_raise_value_error(tmp_path, bad_name):
    src = tmp_path / "src.bin"
    src.write_bytes(b"payload")
    gen = stream_zip([(bad_name, src, 1700000000.0)])
    with pytest.raises(ValueError):
        next(gen)  # 首个条目即校验失败，不产出任何字节


def test_stream_zip_invalid_path_among_valid_entries_aborts(tmp_path):
    good = tmp_path / "good.bin"
    good.write_bytes(b"ok")
    bad = tmp_path / "bad.bin"
    bad.write_bytes(b"bad")
    gen = stream_zip([("ok.bin", good, 1700000000.0), ("../evil.bin", bad, 1700000000.0)])
    first = next(gen)
    assert first[:4] == b"PK\x03\x04"
    with pytest.raises(ValueError):
        list(gen)


@pytest.mark.parametrize("bad_name", [None, b"bytes.bin", 123], ids=["none", "bytes", "int"])
def test_stream_zip_non_string_name_raises_value_error(tmp_path, bad_name):
    src = tmp_path / "src.bin"
    src.write_bytes(b"x")
    with pytest.raises(ValueError):
        list(stream_zip([(bad_name, src, None)]))


def test_stream_zip_allows_dotdot_inside_segment_and_unicode(tmp_path):
    names = ["a..b.jpg", "dir/..hidden", "dir/.hidden", "中文/😀.jpg"]
    entries = []
    expected = {}
    for i, name in enumerate(names):
        p = tmp_path / f"ok_{i}.bin"
        data = f"safe-{i}".encode()
        p.write_bytes(data)
        entries.append((name, p, 1700000000.0))
        expected[name] = data
    _assert_zip_bytes(b"".join(stream_zip(entries)), expected)


def test_stream_zip_missing_file_raises_file_not_found(tmp_path):
    missing = tmp_path / "nope.jpg"
    gen = stream_zip([("a.jpg", missing, None)])  # 构造阶段保持惰性，不打开文件
    with pytest.raises(FileNotFoundError):
        next(gen)

    ok = tmp_path / "ok.jpg"
    ok.write_bytes(b"first-file")
    gen2 = stream_zip([("ok.jpg", ok, 1700000000.0), ("missing.jpg", missing, 1700000000.0)])
    first = next(gen2)
    assert first[:4] == b"PK\x03\x04" and b"ok.jpg" in first
    with pytest.raises(FileNotFoundError):
        list(gen2)

    # 源路径也接受 str
    blob = b"".join(stream_zip([("as_str.jpg", str(ok), 1700000000.0)]))
    _assert_zip_bytes(blob, {"as_str.jpg": b"first-file"})


def test_stream_zip_is_lazy_streams_incrementally_and_releases_handle(tmp_path):
    f1 = tmp_path / "large1.bin"
    f1.write_bytes(_pattern(700 * 1024, 3))
    f2 = tmp_path / "small2.bin"
    f2.write_bytes(b"second")
    before_files = sorted(p.name for p in tmp_path.iterdir())

    pulled: list[str] = []

    def entries():
        pulled.append("one.bin")
        yield ("one.bin", f1, 1700000000.0)
        pulled.append("two.bin")
        yield ("two.bin", f2, 1700000000.0)

    gen = stream_zip(entries())
    assert iter(gen) is gen
    assert pulled == []  # 调用 stream_zip 不消费 entries

    header = next(gen)
    assert pulled == ["one.bin"]  # 只拉取了第一个条目
    assert header[:4] == b"PK\x03\x04"
    assert len(header) == 30 + len(b"one.bin")

    chunk1 = next(gen)
    assert len(chunk1) == CHUNK
    assert pulled == ["one.bin"]
    chunk2 = next(gen)
    assert len(chunk2) == CHUNK
    chunk3 = next(gen)
    assert len(chunk3) == 700 * 1024 - 2 * CHUNK
    descriptor = next(gen)
    assert len(descriptor) == 16 and descriptor[:4] == b"PK\x07\x08"
    assert pulled == ["one.bin"]  # 第一个条目产出完之前不预取第二个条目

    second_header = next(gen)
    assert pulled == ["one.bin", "two.bin"]
    assert second_header[:4] == b"PK\x03\x04" and b"two.bin" in second_header

    rest = list(gen)
    blob = b"".join([header, chunk1, chunk2, chunk3, descriptor, second_header, *rest])
    _assert_zip_bytes(blob, {"one.bin": f1.read_bytes(), "two.bin": b"second"})
    # 全程不在磁盘生成临时文件
    assert sorted(p.name for p in tmp_path.iterdir()) == before_files

    # 生成器提前 close() 会关闭已打开的源文件句柄（Windows 下可立即删除源文件）
    f3 = tmp_path / "closeme.bin"
    f3.write_bytes(_pattern(300 * 1024, 9))
    gen3 = stream_zip([("closeme.bin", f3, None)])
    next(gen3)  # 此时源文件已打开
    gen3.close()
    f3.unlink()
    assert not f3.exists()


# ===========================================================================
# 七、历史缺陷回归（曾复现过的缺陷用例；相关实现已修复，现全部通过）
# ===========================================================================

def test_bug_fractional_port_rejected(tmp_path):
    """回归：_validate_port 不得用 int(value) 把小数截断后静默接受。

    端口必须是 1..65535 的整数（bool/小数/字符串/越界整数均交由 ConfigStore 给出中文校验信息）。
    """
    accepted = []
    for i, value in enumerate([1.5, 15740.5, 65535.9]):
        store = ConfigStore(tmp_path / f"frac_port_{i}", app_root=tmp_path)
        try:
            updated = asyncio.run(store.update(camera_port=value))
            accepted.append((value, updated["camera_port"]))
        except ConfigError:
            pass
    assert accepted == [], f"小数端口未被 ConfigError 拒绝，而是被 int() 截断接受：{accepted}"


def test_bug_infinite_port_raises_config_error(tmp_path):
    """回归：int(float('inf')) 抛 OverflowError 必须转为 ConfigError（而不是 500）。

    ConfigError(ValueError) 才是“配置校验失败”的契约异常；经 PUT /api/config 传入 1e400
    （json 解析为 inf）应返回 400 中文提示而不是 500。
    """
    store = ConfigStore(tmp_path / "inf_port", app_root=tmp_path)
    before = store.public_config()
    with pytest.raises(ConfigError):
        asyncio.run(store.update(camera_port=float("inf")))
    assert store.public_config() == before


def test_bug_guid_validation_accepts_ascii_whitespace(tmp_path):
    """回归：长度 32 的 GUID 不能用 bytes.fromhex 校验（它会跳过 ASCII 空白）。

    " " * 32 会让 fromhex 返回 b""；30 位 hex + 2 个空格会得到 15 字节。非法 GUID 应被重建为
    合法 16 字节 GUID，保证 client_guid_bytes() 始终为 16 字节。
    """
    broken = []
    for i, bad in enumerate([" " * 32, "00112233445566778899aabbccddee  "]):
        data_dir = tmp_path / f"guid_ws_{i}"
        _write_config(data_dir, {
            "camera_ip": "10.0.0.1",
            "camera_port": 15740,
            "backup_dir": "./backup",
            "client_guid": bad,
        })
        store = ConfigStore(data_dir, app_root=tmp_path)
        stored = _read_json(data_dir / "config.json")["client_guid"]
        guid_bytes = store.client_guid_bytes()
        if not (isinstance(stored, str) and HEX32_RE.match(stored) and len(guid_bytes) == 16):
            broken.append((bad, stored, len(guid_bytes)))
    assert broken == [], f"非 32 位 hex 的 GUID 未被重建为合法 16 字节 GUID：{broken}"


def test_tampered_thumb_path_cannot_escape_thumbs_dir(tmp_path):
    """被篡改的 thumb 字段（../、反斜杠、绝对路径）不得让 has_thumb 误报或删除缩略图目录外的文件。"""
    store, hist = _new_history(tmp_path, "tampered_thumb")
    victim = store.data_dir / "victim.txt"
    victim.write_text("keep-me", encoding="utf-8")
    records = []
    for i, bad_thumb in enumerate(
        ["../victim.txt", r"..\victim.txt", str(victim), "../config.json", "a/b.jpg"]
    ):
        pid = f"tamper{i}"
        rec, _backup, _thumb = _photo_assets(tmp_path, hist, pid, with_backup=False, with_thumb=False)
        rec["thumb"] = bad_thumb
        records.append(rec)
    _add_all(hist, records)

    for rec in records:
        assert hist.public_photo(rec)["has_thumb"] is False, rec["thumb"]

    result = asyncio.run(hist.remove_photos([r["id"] for r in records], delete_backup=False))
    assert sorted(result["removed"]) == sorted(r["id"] for r in records)
    assert victim.is_file() and victim.read_text(encoding="utf-8") == "keep-me"
    assert (store.data_dir / "config.json").is_file()


def test_bug_remove_photos_save_failure_rolls_back_memory_and_keeps_files(tmp_path, monkeypatch):
    """回归 F4：先落盘墓碑再删文件；落盘失败时内存、磁盘、备份原图与缩略图全部保持未删。"""
    _, hist = _new_history(tmp_path)
    r1, b1, t1 = _photo_assets(tmp_path, hist, "pid_f4_1", data=b"one")
    r2, b2, t2 = _photo_assets(tmp_path, hist, "pid_f4_2", data=b"two")
    _add_all(hist, [r1, r2])
    real_write = storage.atomic_write_json

    def disk_full(path, data):
        raise OSError("disk full (simulated)")

    monkeypatch.setattr(storage, "atomic_write_json", disk_full)
    with pytest.raises(OSError, match="disk full"):
        asyncio.run(hist.remove_photos(None, delete_backup=True))

    # 内存：两条仍 active 且无残留 status_changed_at
    for rec in (r1, r2):
        current = hist.get(rec["id"])
        assert current["status"] == "active"
        assert "status_changed_at" not in current
    assert sorted(p["id"] for p in hist.list_active_public()) == sorted([r1["id"], r2["id"]])
    # 磁盘 JSON 未被改写：仍为 active
    disk = _read_json(hist.history_path)
    for rec in (r1, r2):
        assert disk["items"][rec["id"]]["status"] == "active"
        assert "status_changed_at" not in disk["items"][rec["id"]]
    # 备份原图与缩略图均未被删除（落盘失败时一个文件都不删）
    assert b1.is_file() and b1.read_bytes() == b"one"
    assert b2.is_file() and b2.read_bytes() == b"two"
    assert t1.is_file() and t2.is_file()

    # 解除故障后重试：两条全部移除并落墓碑
    monkeypatch.setattr(storage, "atomic_write_json", real_write)
    result = asyncio.run(hist.remove_photos(None, delete_backup=True))
    assert result["removed"] == [r1["id"], r2["id"]]
    assert result["backups_deleted"] == 2
    assert result["backups_missing"] == 0
    assert result["failed"] == []
    for backup, thumb in ((b1, t1), (b2, t2)):
        assert not backup.exists() and not thumb.exists()
    disk = _read_json(hist.history_path)
    for rec in (r1, r2):
        assert hist.get(rec["id"])["status"] == "deleted"
        assert disk["items"][rec["id"]]["status"] == "deleted"
        assert disk["items"][rec["id"]].get("status_changed_at")


def test_bug_add_cancel_waits_for_save_and_keeps_memory_disk_consistent(tmp_path, monkeypatch):
    """回归 F7：add 落盘中被取消时必须等写线程结束；写入成功则内存与磁盘都保留该记录。"""
    _, hist = _new_history(tmp_path)
    real_write = storage.atomic_write_json

    def slow_write(path, data):
        time.sleep(0.3)
        real_write(path, data)

    monkeypatch.setattr(storage, "atomic_write_json", slow_write)
    rec = _make_record("pid_cancel_ok")

    async def scenario():
        task = asyncio.create_task(hist.add(rec))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.5)

    asyncio.run(scenario())
    assert hist.has("pid_cancel_ok") is True
    disk = _read_json(hist.history_path)
    assert disk["items"]["pid_cancel_ok"]["status"] == "active"


def test_bug_add_cancel_with_save_failure_rolls_back_memory_and_disk(tmp_path, monkeypatch):
    """回归 F7：取消时若写线程失败，应抛出真实 OSError，内存与磁盘均不保留该记录。"""
    _, hist = _new_history(tmp_path)

    def slow_fail(path, data):
        time.sleep(0.3)
        raise OSError("disk full (simulated)")

    monkeypatch.setattr(storage, "atomic_write_json", slow_fail)
    rec = _make_record("pid_cancel_fail")

    async def scenario():
        task = asyncio.create_task(hist.add(rec))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(OSError, match="disk full"):
            await task

    asyncio.run(scenario())
    assert hist.has("pid_cancel_fail") is False
    assert hist.all_items() == []
    assert not hist.history_path.exists()


def test_bug_generate_thumbnail_probe_oserror_returns_none(tmp_path, monkeypatch):
    """回归：缩略图失败后探测原图尺寸若抛 OSError，应降级为 (None, None, None) 而非向上泄漏。"""
    _, hist = _new_history(tmp_path)
    src = tmp_path / "broken.jpg"
    src.write_bytes(b"not an image")

    def fail_thumb(source, dest, max_size=640):
        raise ValueError("decode failed")

    def probe_boom(source):
        raise OSError("device removed")

    monkeypatch.setattr(storage, "_generated_thumbnail", fail_thumb)
    monkeypatch.setattr(storage, "_probe_dimensions", probe_boom)

    assert asyncio.run(hist.generate_thumbnail(src, "pid_probe_oserror")) == (None, None, None)

