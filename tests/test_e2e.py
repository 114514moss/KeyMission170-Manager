"""端到端验收测试：真实子进程启动 mock_camera.py + main.py，经 HTTP/WebSocket 驱动全流程。

运行（PowerShell，在项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_e2e.py -q -s

覆盖：配置热更新、历史同步（倒序/去重/跳过视频）、新拍 ObjectAdded 插队、缩略图、
心跳保活、单张下载、流式 ZIP、两种删除模式、断线重连后的断点续传与墓碑语义。
"""
from __future__ import annotations

import asyncio
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import httpx
import pytest
import websockets
from PIL import Image

ROOT = Path(__file__).resolve().parent.parent
HISTORY_COUNT = 8


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _tail(path: Path, lines: int = 40) -> str:
    try:
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return "<no log>"
    return "\n".join(content[-lines:])


async def _wait_http(url: str, timeout: float = 25.0) -> None:
    deadline = time.monotonic() + timeout
    # trust_env=False：本机回环访问绝不走系统/环境变量代理（Windows 可能配置了 127.0.0.1:7897 代理）
    async with httpx.AsyncClient(timeout=1.5, trust_env=False) as client:
        while time.monotonic() < deadline:
            try:
                resp = await client.get(url)
                if resp.status_code == 200:
                    return
            except Exception:
                pass
            await asyncio.sleep(0.15)
    raise TimeoutError(f"HTTP 服务未就绪: {url}")


class WSCollector:
    def __init__(self, ws):
        self.ws = ws
        self.messages: list[dict] = []
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._reader())
        await self.wait(lambda m: m.get("type") == "snapshot", timeout=10, desc="snapshot")

    async def _reader(self) -> None:
        try:
            async for raw in self.ws:
                self.messages.append(json.loads(raw))
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def wait(self, predicate, timeout: float = 25.0, desc: str = "message") -> dict:
        deadline = time.monotonic() + timeout
        while True:
            for msg in list(self.messages):
                try:
                    if predicate(msg):
                        return msg
                except Exception:
                    continue
            if time.monotonic() > deadline:
                recent = [m.get("type") for m in self.messages[-8:]]
                raise TimeoutError(f"等待 WebSocket 消息超时: {desc}; 最近消息类型={recent}")
            await asyncio.sleep(0.04)

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            await self.ws.close()
        except Exception:
            pass


async def _get_state(client: httpx.AsyncClient, base: str) -> dict:
    resp = await client.get(f"{base}/api/state")
    assert resp.status_code == 200, resp.text
    return resp.json()


async def _wait_state(client, base, predicate, timeout: float = 35.0, desc: str = "state"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = await _get_state(client, base)
        if predicate(last):
            return last
        await asyncio.sleep(0.12)
    raise TimeoutError(f"等待后端状态超时: {desc}; last={json.dumps(last, ensure_ascii=False)[:900]}")


async def _run_scenario(tmp: Path) -> None:
    ptp_port = _free_port()
    ctrl_port = _free_port()
    http_port = _free_port()
    base = f"http://127.0.0.1:{http_port}"
    ctrl = f"http://127.0.0.1:{ctrl_port}"
    data_dir = tmp / "data"
    backup_dir = tmp / "backup"
    mock_log = tmp / "mock.log"
    back_log = tmp / "backend.log"

    env = os.environ.copy()
    env.update(
        {
            "KM170_DATA_DIR": str(data_dir),
            "KM170_PORT": str(http_port),
            "KM170_NO_BROWSER": "1",
            "KM170_OPEN_BROWSER": "",
            "PYTHONUTF8": "1",
            "PYTHONUNBUFFERED": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    )

    mock_cmd = [
        sys.executable, "-u", "mock_camera.py",
        "--host", "127.0.0.1", "--port", str(ptp_port),
        "--history", str(HISTORY_COUNT), "--interval", "0",
        "--control-port", str(ctrl_port),
        "--chunk-size", "16384", "--chunk-delay-ms", "15",
        "--width", "1600", "--height", "1200",
    ]
    back_cmd = [sys.executable, "-u", "main.py"]

    mock_proc = backend_proc = None
    mock_out = back_out = None
    collector: WSCollector | None = None
    failed = False
    try:
        mock_out = open(mock_log, "w", encoding="utf-8")
        back_out = open(back_log, "w", encoding="utf-8")
        mock_proc = subprocess.Popen(mock_cmd, cwd=str(ROOT), env=env, stdout=mock_out, stderr=subprocess.STDOUT)
        await _wait_http(f"{ctrl}/status", timeout=30)

        async with httpx.AsyncClient(timeout=15.0, trust_env=False) as client:
            # 模拟器初始状态：8 张照片 + 1 个 MP4 + 1 个 THM
            st = (await client.get(f"{ctrl}/status")).json()
            objs = st["objects"]
            assert sum(1 for o in objs if o["is_image"]) == HISTORY_COUNT, objs
            assert any(o["filename"].upper().endswith(".MP4") for o in objs)
            assert any(o["filename"].upper().endswith(".THM") for o in objs)

            # 启动真实后端进程（默认配置 192.168.1.1，不应阻塞启动）
            backend_proc = subprocess.Popen(back_cmd, cwd=str(ROOT), env=env, stdout=back_out, stderr=subprocess.STDOUT)
            await _wait_http(f"{base}/api/health", timeout=30)

            # 首页由 FastAPI 托管，且包含关键前端内容
            page = await client.get(f"{base}/")
            assert page.status_code == 200
            assert "text/html" in page.headers.get("content-type", "")
            assert "KeyMission" in page.text

            # 首次快照
            ws = await websockets.connect(
                f"ws://127.0.0.1:{http_port}/ws", max_size=8 * 1024 * 1024, proxy=None
            )
            collector = WSCollector(ws)
            await collector.start()
            snap = collector.messages[0]
            assert snap["data"]["status"]["camera_ip"] == "192.168.1.1"
            assert snap["data"]["config"]["camera_port"] == 15740
            assert isinstance(snap["data"]["photos"], list) and snap["data"]["photos"] == []

            # 旧配置校验：非法输入必须被拒绝且不落盘
            bad_ip = await client.put(f"{base}/api/config", json={"camera_ip": "http://192.168.1.1"})
            assert bad_ip.status_code in (400, 422), bad_ip.text
            bad_port = await client.put(f"{base}/api/config", json={"camera_port": 70000})
            assert bad_port.status_code in (400, 422), bad_port.text
            not_dir = tmp / "not_a_dir.txt"
            not_dir.write_text("x", encoding="utf-8")
            bad_dir = await client.put(f"{base}/api/config", json={"backup_dir": str(not_dir)})
            assert bad_dir.status_code == 400, bad_dir.text
            cfg_now = (await client.get(f"{base}/api/config")).json()
            assert cfg_now["camera_ip"] == "192.168.1.1"

            # 网页端保存相机 IP/端口与备份目录：实时生效并重连
            put = await client.put(
                f"{base}/api/config",
                json={"camera_ip": "127.0.0.1", "camera_port": ptp_port, "backup_dir": str(backup_dir)},
            )
            assert put.status_code == 200, put.text
            cfg = put.json()
            assert cfg["camera_ip"] == "127.0.0.1" and cfg["camera_port"] == ptp_port
            assert Path(cfg["backup_dir_resolved"]) == backup_dir.resolve()
            await collector.wait(lambda m: m.get("type") == "config" and m["data"]["camera_ip"] == "127.0.0.1", timeout=8, desc="config 广播")

            # 等待连接成功并进入历史同步阶段，然后立刻触发一张“新拍”验证插队
            await collector.wait(
                lambda m: m.get("type") == "progress" and m["data"].get("phase") == "history",
                timeout=30, desc="历史同步开始",
            )
            cap = await client.post(f"{ctrl}/capture")
            assert cap.status_code == 200, cap.text
            live = cap.json()
            live_name = live["filename"]
            assert live_name.upper().endswith(".JPG")

            # 等待 8 张历史 + 1 张新拍全部入库
            state = await _wait_state(
                client, base,
                lambda s: s["status"]["state"] == "connected" and len(s["photos"]) == HISTORY_COUNT + 1,
                timeout=45, desc="历史+新拍全部同步",
            )
            photos = state["photos"]
            names = [p["filename"] for p in photos]
            assert live_name in names
            assert len(set(names)) == HISTORY_COUNT + 1
            assert not any(n.upper().endswith((".MP4", ".THM")) for n in names)
            # 倒序：capture_time 降序
            keys = [(p["capture_time"], p["added_at"]) for p in photos]
            assert keys == sorted(keys, reverse=True), keys

            # 新拍必须插队：photo_added 顺序中，live 照片应出现在绝大多数历史照片之前
            added_events = [m["data"]["filename"] for m in collector.messages if m.get("type") == "photo_added"]
            assert len(added_events) == HISTORY_COUNT + 1, added_events
            live_index = added_events.index(live_name)
            assert live_index <= 3, f"新拍未优先拉取: {added_events}"

            # 历史照片 + 新拍照片的硬盘原图 / 缩略图 / 元数据
            for photo in photos:
                bp = Path(photo["backup_path"])
                assert bp.is_file(), f"缺少备份原图: {bp}"
                assert backup_dir.resolve() in bp.resolve().parents
                assert bp.name == photo["filename"]
                assert bp.parent.name == photo["capture_time"][:10]
                assert photo["size"] == bp.stat().st_size
                with Image.open(bp) as im:
                    assert im.size == (1600, 1200)
                assert (photo["width"], photo["height"]) == (1600, 1200)
                assert photo["has_thumb"] is True
                th = await client.get(f"{base}{photo['thumb_url']}")
                assert th.status_code == 200 and th.headers["content-type"].startswith("image/jpeg")
                with Image.open(io.BytesIO(th.content)) as tim:
                    assert max(tim.size) <= 640
                for key in ("preview_url", "download_url"):
                    assert photo[key].startswith("/api/photos/")
            live_photo = next(p for p in photos if p["filename"] == live_name)
            assert live_photo["source"] == "live"
            assert sum(1 for p in photos if p["source"] == "history") == HISTORY_COUNT

            # 记录心跳基线，稍后（穿插其他操作）验证 10~15s 心跳
            hb0 = state["status"]["last_heartbeat"]
            gd0 = (await client.get(f"{ctrl}/status")).json()["get_device_info_count"]
            hb_deadline = time.monotonic() + 13.5

            # 单张原图下载 / 内联预览
            p0 = photos[0]
            original = Path(p0["backup_path"]).read_bytes()
            dl = await client.get(f"{base}{p0['download_url']}")
            assert dl.status_code == 200 and dl.content == original
            assert "attachment" in dl.headers.get("content-disposition", "").lower()
            inline = await client.get(f"{base}{p0['preview_url']}")
            assert inline.status_code == 200 and inline.content == original
            assert "inline" in inline.headers.get("content-disposition", "").lower()

            # 批量打包 ZIP（流式）并校验内容
            zip_ids = [photos[0]["id"], photos[2]["id"], photos[-1]["id"]]
            zr = await client.post(f"{base}/api/photos/zip", json={"ids": zip_ids}, timeout=30)
            assert zr.status_code == 200, zr.text
            assert zr.headers["content-type"].startswith("application/zip")
            assert ".zip" in zr.headers.get("content-disposition", "")
            with zipfile.ZipFile(io.BytesIO(zr.content)) as zf:
                assert zf.testzip() is None
                znames = zf.namelist()
                assert len(znames) == len(zip_ids)
                by_id = {p["id"]: p for p in photos}
                for zname in znames:
                    fname = zname.rsplit("/", 1)[-1]
                    matched = next(p for p in photos if p["filename"] == fname)
                    assert zname == f"{matched['capture_time'][:10]}/{fname}"
                    assert zf.read(zname) == Path(matched["backup_path"]).read_bytes()
            empty_zip = await client.post(f"{base}/api/photos/zip", json={"ids": []})
            assert empty_zip.status_code in (400, 404, 422)

            # 删除模式 A：仅移除网页预览缓存，保留硬盘原图，且后续重连不重下
            victim_a = photos[1]
            da = await client.request("DELETE", f"{base}/api/photos", json={"ids": [victim_a["id"]], "delete_backup": False})
            assert da.status_code == 200, da.text
            da_json = da.json()
            assert da_json["removed"] == [victim_a["id"]]
            assert da_json["kept_backups"] == 1 and da_json["backups_deleted"] == 0
            assert Path(victim_a["backup_path"]).is_file()
            assert (await client.get(f"{base}{victim_a['thumb_url']}")).status_code == 404
            await collector.wait(
                lambda m: m.get("type") == "photos_removed" and victim_a["id"] in m["data"]["ids"],
                timeout=8, desc="photos_removed(cache_removed)",
            )

            # 删除模式 B：同时删除硬盘备份原文件
            victim_b = photos[3]
            db = await client.request("DELETE", f"{base}/api/photos", json={"ids": [victim_b["id"]], "delete_backup": True})
            assert db.status_code == 200, db.text
            db_json = db.json()
            assert db_json["removed"] == [victim_b["id"]]
            assert db_json["backups_deleted"] == 1, db_json
            assert not Path(victim_b["backup_path"]).exists()
            assert (await client.get(f"{base}{victim_b['thumb_url']}")).status_code == 404
            remaining = await _get_state(client, base)
            assert len(remaining["photos"]) == HISTORY_COUNT + 1 - 2
            assert victim_a["id"] not in {p["id"] for p in remaining["photos"]}
            assert victim_b["id"] not in {p["id"] for p in remaining["photos"]}

            # 心跳验证（连接必须保持，期间穿插的其他操作不影响心跳协程）
            sleep_left = hb_deadline - time.monotonic()
            if sleep_left > 0:
                await asyncio.sleep(sleep_left)
            hb_state = await _get_state(client, base)
            assert hb_state["status"]["state"] == "connected", hb_state["status"]
            hb1 = hb_state["status"]["last_heartbeat"]
            assert hb1 and hb1 != hb0, f"心跳未更新: {hb0} -> {hb1}"
            gd1 = (await client.get(f"{ctrl}/status")).json()["get_device_info_count"]
            assert gd1 > gd0, f"相机未收到 GetDeviceInfo 心跳: {gd0} -> {gd1}"

            # 断线重连与断点续传：强制踢掉全部 PTP/IP 连接，再在断线期间新增一张照片
            drop = await client.post(f"{ctrl}/disconnect")
            assert drop.status_code == 200 and drop.json()["dropped"] >= 1
            missed = (await client.post(f"{ctrl}/capture")).json()
            missed_name = missed["filename"]
            state2 = await _wait_state(
                client, base,
                lambda s: s["status"]["state"] == "connected"
                and len(s["photos"]) == HISTORY_COUNT + 1 - 2 + 1
                and any(p["filename"] == missed_name for p in s["photos"]),
                timeout=40, desc="断线重连后断点续传",
            )
            names2 = {p["filename"] for p in state2["photos"]}
            assert missed_name in names2
            assert len(state2["photos"]) == HISTORY_COUNT
            # 墓碑语义：仅删缓存的那张原图仍在硬盘；已删备份的不会因重连而恢复；都不再出现在列表
            assert Path(victim_a["backup_path"]).is_file()
            assert not Path(victim_b["backup_path"]).exists()
            assert victim_a["filename"] not in names2 and victim_b["filename"] not in names2

            # 历史文件记录校验
            hist = json.loads((data_dir / "synced_history.json").read_text(encoding="utf-8"))
            items = hist["items"]
            assert items[victim_a["id"]]["status"] == "cache_removed"
            assert items[victim_b["id"]]["status"] == "deleted"
            assert items[next(p["id"] for p in state2["photos"])]["status"] == "active"

            # 一键清空列表（仅移除网页预览缓存选项）：全部隐藏、原图保留
            backups_before = {Path(p["backup_path"]) for p in state2["photos"]}
            ca = await client.request("DELETE", f"{base}/api/photos", json={"delete_backup": False})
            assert ca.status_code == 200, ca.text
            ca_json = ca.json()
            assert len(ca_json["removed"]) == len(state2["photos"])
            assert all(p.is_file() for p in backups_before)
            cleared = await _get_state(client, base)
            assert cleared["photos"] == []
            await collector.wait(
                lambda m: m.get("type") == "photos_removed" and set(m["data"]["ids"]) == set(ca_json["removed"]),
                timeout=8, desc="photos_removed(清空)",
            )

            # 配置持久化 & 内部 GUID 稳定
            saved = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))
            assert saved["camera_ip"] == "127.0.0.1" and saved["camera_port"] == ptp_port
            assert saved["backup_dir"] == str(backup_dir)
            assert len(saved.get("client_guid", "")) == 32
            # 对已清空列表再次同步同一批相机照片：墓碑去重，不应重新出现
            await client.post(f"{base}/api/camera/reconnect")
            await asyncio.sleep(1.5)
            re_state = await _get_state(client, base)
            assert re_state["photos"] == [], f"清空后的照片在重连后又出现: {[p['filename'] for p in re_state['photos']]}"
    except Exception:
        failed = True
        raise
    finally:
        if collector is not None:
            await collector.close()
        for proc in (backend_proc, mock_proc):
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    await asyncio.to_thread(proc.wait, 6)
                except Exception:
                    proc.kill()
        for fh in (mock_out, back_out):
            if fh is not None:
                try:
                    fh.close()
                except Exception:
                    pass
        if failed:
            print("\n===== mock_camera.py 日志尾部 =====\n" + _tail(mock_log))
            print("\n===== main.py 日志尾部 =====\n" + _tail(back_log))


def test_full_pipeline_end_to_end():
    tmp = Path(tempfile.mkdtemp(prefix="km170-e2e-"))
    try:
        asyncio.run(asyncio.wait_for(_run_scenario(tmp), timeout=130))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    test_full_pipeline_end_to_end()
