"""补充端到端验收测试：真实子进程 mock_camera.py + main.py，覆盖 test_e2e.py 未测场景。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_e2e_extra.py -q -p no:cacheprovider

覆盖场景（均使用动态空闲端口 + tmp_path 临时数据/备份目录）：
  1. 后端默认相机不可达：/ 与 /api/state 快速返回（<3s）、last_error 出现；PUT 到 mock 后连接并同步；
  2. --history 0 模拟器（仍有 MP4/THM）：最终 done 文案“相机内照片均已备份”，随后 /capture 实时入库；
  3. 仅改 backup_dir 热更新（同 IP/端口）：不重连、新拍落入新目录、旧照片仍可下载、日志可查；
  4. 同会话连续 capture 3 张：全部入库、无重复 id/文件、无 .part 残留；
  5. 坏 JSON / 非法配置 / 未知路由等非法 HTTP 不破坏运行。
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import websockets
from PIL import Image

ROOT = Path(__file__).resolve().parent.parent
EXPECTED_SIZE = (1600, 1200)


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


def _base_env(data_dir: Path, http_port: int) -> dict[str, str]:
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
    return env


def _mock_cmd(ptp_port: int, ctrl_port: int, history: int) -> list[str]:
    return [
        sys.executable, "-u", "mock_camera.py",
        "--host", "127.0.0.1", "--port", str(ptp_port),
        "--history", str(history), "--interval", "0",
        "--control-port", str(ctrl_port),
        "--chunk-size", "65536", "--chunk-delay-ms", "0",
        "--width", "1600", "--height", "1200",
    ]


def _backend_cmd() -> list[str]:
    return [sys.executable, "-u", "main.py"]


class _Proc:
    """只管理本测试自行启动的子进程：stop() 仅终止自己持有的句柄，不波及其他进程。"""

    def __init__(self, name: str, cmd: list[str], env: dict[str, str], log_path: Path) -> None:
        self.name = name
        self.log_path = log_path
        self._fh = open(log_path, "w", encoding="utf-8")
        self.proc = subprocess.Popen(cmd, cwd=str(ROOT), env=env, stdout=self._fh, stderr=subprocess.STDOUT)

    def stop(self) -> None:
        proc = self.proc
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(6)
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.wait(3)
                except Exception:
                    pass
        try:
            self._fh.close()
        except Exception:
            pass


def _wait_http_sync(url: str, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    # trust_env=False：回环请求绝不走系统/环境变量代理
    with httpx.Client(timeout=1.5, trust_env=False) as client:
        while time.monotonic() < deadline:
            try:
                if client.get(url).status_code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.12)
    raise TimeoutError(f"HTTP 服务未就绪: {url}")


async def _wait_http(url: str, timeout: float = 25.0) -> None:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient(timeout=1.5, trust_env=False) as client:
        while time.monotonic() < deadline:
            try:
                if (await client.get(url)).status_code == 200:
                    return
            except Exception:
                pass
            await asyncio.sleep(0.12)
    raise TimeoutError(f"HTTP 服务未就绪: {url}")


class WSCollector:
    def __init__(self, ws) -> None:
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


async def _open_ws(http_port: int) -> WSCollector:
    # proxy=None：本机回环 WebSocket 绝不被系统代理劫持
    ws = await websockets.connect(
        f"ws://127.0.0.1:{http_port}/ws", max_size=8 * 1024 * 1024, proxy=None
    )
    collector = WSCollector(ws)
    await collector.start()
    return collector


async def _get_state(client: httpx.AsyncClient, base: str) -> dict:
    resp = await client.get(f"{base}/api/state")
    assert resp.status_code == 200, resp.text
    return resp.json()


async def _wait_state(client, base, predicate, timeout: float = 35.0, desc: str = "state", interval: float = 0.12):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = await _get_state(client, base)
        if predicate(last):
            return last
        await asyncio.sleep(interval)
    raise TimeoutError(f"等待后端状态超时: {desc}; last={json.dumps(last, ensure_ascii=False)[:900]}")


# ---------------------------------------------------------------------------
# 场景 1：默认相机不可达时启动不阻塞；改配置到 mock 后连接并同步
# ---------------------------------------------------------------------------

async def _scenario_default_unreachable(tmp: Path) -> None:
    ptp_port, ctrl_port, http_port = _free_port(), _free_port(), _free_port()
    base = f"http://127.0.0.1:{http_port}"
    ctrl = f"http://127.0.0.1:{ctrl_port}"
    data_dir = tmp / "data"
    backup_dir = tmp / "backup"
    mock_log = tmp / "mock.log"
    back_log = tmp / "backend.log"
    env = _base_env(data_dir, http_port)

    procs: list[_Proc] = []
    col: WSCollector | None = None
    failed = False
    try:
        mock = _Proc("mock_camera.py", _mock_cmd(ptp_port, ctrl_port, history=2), env, mock_log)
        procs.append(mock)
        await _wait_http(f"{ctrl}/status", timeout=30)

        async with httpx.AsyncClient(timeout=15.0, trust_env=False) as client:
            mock_objs = (await client.get(f"{ctrl}/status")).json()["objects"]
            expect_images = {o["filename"] for o in mock_objs if o["is_image"]}
            assert len(expect_images) == 2, mock_objs
            assert any(o["filename"].upper().endswith(".MP4") for o in mock_objs)
            assert any(o["filename"].upper().endswith(".THM") for o in mock_objs)

            back = _Proc("main.py", _backend_cmd(), env, back_log)
            procs.append(back)
            await _wait_http(f"{base}/api/health", timeout=30)

            # 1) 默认相机（192.168.1.1:15740）不可达：/ 与 /api/state 必须快速返回（<3s）
            t0 = time.perf_counter()
            page = await client.get(f"{base}/", timeout=3.0)
            t_index = time.perf_counter() - t0
            t0 = time.perf_counter()
            resp = await client.get(f"{base}/api/state", timeout=3.0)
            t_state = time.perf_counter() - t0
            assert page.status_code == 200 and "text/html" in page.headers.get("content-type", "")
            assert "KeyMission" in page.text
            assert resp.status_code == 200
            assert t_index < 3.0, f"首页 / 响应过慢（疑似被相机连接阻塞）: {t_index:.3f}s"
            assert t_state < 3.0, f"/api/state 响应过慢（疑似被相机连接阻塞）: {t_state:.3f}s"
            init = resp.json()
            assert init["config"]["camera_ip"] == "192.168.1.1", init["config"]
            assert init["config"]["camera_port"] == 15740, init["config"]
            assert init["status"]["camera_ip"] == "192.168.1.1"
            assert init["status"]["camera_port"] == 15740
            assert init["status"]["state"] in ("connecting", "disconnected"), init["status"]
            assert back.proc.poll() is None

            # 2) 等待默认相机连接失败写入 last_error（不设上限过紧：握手读超时 io_timeout=15s）
            st_err = await _wait_state(
                client, base,
                lambda s: bool(s["status"].get("last_error")),
                timeout=22.0, desc="默认相机不可达 last_error", interval=0.2,
            )
            assert "连接相机" in st_err["status"]["last_error"], st_err["status"]
            assert st_err["status"]["state"] == "connecting", st_err["status"]
            assert any(l["level"] == "error" and "连接相机" in l["message"] for l in st_err["logs"]), st_err["logs"]
            t0 = time.perf_counter()
            await _get_state(client, base)
            assert time.perf_counter() - t0 < 3.0, "出现 last_error 后 /api/state 变慢"

            # 3) WS 快照应带 last_error；随后 PUT 配置指向 mock
            col = await _open_ws(http_port)
            snap = col.messages[0]["data"]
            assert snap["status"]["state"] == "connecting", snap["status"]
            assert "连接相机" in snap["status"]["last_error"], snap["status"]
            assert snap["photos"] == []

            put = await client.put(
                f"{base}/api/config",
                json={"camera_ip": "127.0.0.1", "camera_port": ptp_port, "backup_dir": str(backup_dir)},
            )
            assert put.status_code == 200, put.text
            await col.wait(
                lambda m: m.get("type") == "config" and m["data"]["camera_ip"] == "127.0.0.1",
                timeout=8, desc="config 广播",
            )

            # 4) 连接成功并完成 2 张历史照片同步
            state = await _wait_state(
                client, base,
                lambda s: s["status"]["state"] == "connected" and len(s["photos"]) == 2,
                timeout=25.0, desc="PUT 到 mock 后连接并同步",
            )
            assert state["status"]["last_error"] is None, state["status"]
            assert state["status"]["camera_ip"] == "127.0.0.1"
            assert state["status"]["camera_port"] == ptp_port
            assert {p["filename"] for p in state["photos"]} == expect_images
            for p in state["photos"]:
                bp = Path(p["backup_path"])
                assert bp.is_file(), f"缺少备份原图: {bp}"
                assert backup_dir.resolve() in bp.resolve().parents
                assert p["size"] == bp.stat().st_size
                assert p["source"] == "history"
                with Image.open(bp) as im:
                    assert im.size == EXPECTED_SIZE
            for name in expect_images:
                await col.wait(
                    lambda m, n=name: m.get("type") == "photo_added" and m["data"]["filename"] == n,
                    timeout=8, desc=f"photo_added {name}",
                )
            logs_tail = [l["message"] for l in state["logs"]]
            assert any("已连接相机" in m for m in logs_tail), logs_tail
            saved = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))
            assert saved["camera_ip"] == "127.0.0.1" and saved["camera_port"] == ptp_port
            assert saved["backup_dir"] == str(backup_dir)
    except BaseException:
        failed = True
        raise
    finally:
        if col is not None:
            await col.close()
        for proc in reversed(procs):
            proc.stop()
        if failed:
            print("\n===== mock_camera.py 日志尾部 =====\n" + _tail(mock_log))
            print("\n===== main.py 日志尾部 =====\n" + _tail(back_log))


def test_default_camera_unreachable_startup_then_configure_and_sync(tmp_path):
    asyncio.run(asyncio.wait_for(_scenario_default_unreachable(tmp_path), timeout=45))


# ---------------------------------------------------------------------------
# 共享真实子进程栈：mock_camera(--history 0，仍有 MP4/THM) + main.py
# 场景 2~5 共用同一会话以控制总时长；每个场景仍可单独运行（_ensure_configured 兜底）。
# ---------------------------------------------------------------------------

def _mock_config_payload(stack) -> dict:
    return {"camera_ip": "127.0.0.1", "camera_port": stack.ptp_port, "backup_dir": str(stack.backup_dir)}


def _print_stack_logs(stack) -> None:
    print("\n===== mock_camera.py 日志尾部 =====\n" + _tail(stack.mock_log))
    print("\n===== main.py 日志尾部 =====\n" + _tail(stack.back_log))


async def _ensure_configured(client: httpx.AsyncClient, stack) -> None:
    """确保后端已指向 mock（场景单独运行时的兜底；已配置时不产生任何写操作）。"""
    cfg = (await client.get(f"{stack.base}/api/config")).json()
    if cfg.get("camera_ip") == "127.0.0.1" and int(cfg.get("camera_port") or 0) == stack.ptp_port:
        return
    put = await client.put(f"{stack.base}/api/config", json=_mock_config_payload(stack))
    assert put.status_code == 200, put.text
    await _wait_state(
        client, stack.base, lambda s: s["status"]["state"] == "connected",
        timeout=25.0, desc="配置 mock 后连接成功",
    )


@pytest.fixture(scope="module")
def live_stack(tmp_path_factory):
    """启动 mock_camera --history 0 + main.py；场景 2~5 共享，finally 仅终止本 fixture 自启进程。"""
    tmp = tmp_path_factory.mktemp("live-stack")
    ptp_port, ctrl_port, http_port = _free_port(), _free_port(), _free_port()
    base = f"http://127.0.0.1:{http_port}"
    ctrl = f"http://127.0.0.1:{ctrl_port}"
    data_dir = tmp / "data"
    backup_dir = tmp / "backup"
    mock_log = tmp / "mock.log"
    back_log = tmp / "backend.log"
    env = _base_env(data_dir, http_port)
    procs: list[_Proc] = []
    try:
        mock = _Proc("mock_camera.py", _mock_cmd(ptp_port, ctrl_port, history=0), env, mock_log)
        procs.append(mock)
        _wait_http_sync(f"{ctrl}/status", timeout=30)
        backend = _Proc("main.py", _backend_cmd(), env, back_log)
        procs.append(backend)
        _wait_http_sync(f"{base}/api/health", timeout=30)
        stack = SimpleNamespace(
            tmp=tmp, ptp_port=ptp_port, ctrl_port=ctrl_port, http_port=http_port,
            base=base, ctrl=ctrl, data_dir=data_dir, backup_dir=backup_dir,
            mock_log=mock_log, back_log=back_log, mock=mock, backend=backend,
        )
        yield stack
    except BaseException:
        print("\n===== [fixture] mock_camera.py 日志尾部 =====\n" + _tail(mock_log))
        print("\n===== [fixture] main.py 日志尾部 =====\n" + _tail(back_log))
        raise
    finally:
        for proc in reversed(procs):
            proc.stop()


# ---------------------------------------------------------------------------
# 场景 2：--history 0（仍有 MP4/THM）→ done 文案“相机内照片均已备份” → /capture 实时入库
# ---------------------------------------------------------------------------

async def _scenario_history_zero(stack) -> None:
    async with httpx.AsyncClient(timeout=15.0, trust_env=False) as client:
        # 模拟器初始只有 MP4 + THM 两个非照片对象
        mobjs = (await client.get(f"{stack.ctrl}/status")).json()["objects"]
        assert any(o["filename"].upper().endswith(".MP4") for o in mobjs), mobjs
        assert any(o["filename"].upper().endswith(".THM") for o in mobjs), mobjs
        assert not any(o["is_image"] for o in mobjs), mobjs

        col = await _open_ws(stack.http_port)
        try:
            snap = col.messages[0]["data"]
            assert snap["config"]["camera_ip"] == "192.168.1.1", snap["config"]
            assert snap["photos"] == []

            put = await client.put(f"{stack.base}/api/config", json=_mock_config_payload(stack))
            assert put.status_code == 200, put.text
            await col.wait(
                lambda m: m.get("type") == "config" and m["data"]["camera_ip"] == "127.0.0.1",
                timeout=8, desc="config 广播",
            )
            done = await col.wait(
                lambda m: m.get("type") == "progress"
                and m["data"].get("phase") == "done"
                and m["data"].get("label") == "相机内照片均已备份",
                timeout=15, desc="history=0 done 文案",
            )
            assert done["data"]["total"] == 0 and done["data"]["current"] == 0, done["data"]

            st = await _get_state(client, stack.base)
            assert st["status"]["state"] == "connected", st["status"]
            assert st["progress"]["phase"] == "done", st["progress"]
            assert st["progress"]["label"] == "相机内照片均已备份", st["progress"]
            assert st["progress"]["total"] == 0 and st["progress"]["percent"] == 100, st["progress"]
            assert st["photos"] == [], "MP4/THM 干扰项不应入库"
            msgs = [l["message"] for l in st["logs"]]
            assert any("跳过非照片 2 个" in m for m in msgs), msgs

            # /capture 后新拍实时出现（ObjectAdded → 下载 → photo_added）
            t0 = time.monotonic()
            cap = await client.post(f"{stack.ctrl}/capture")
            assert cap.status_code == 200, cap.text
            live_name = cap.json()["filename"]
            assert live_name.upper().endswith(".JPG")
            st2 = await _wait_state(
                client, stack.base,
                lambda s: len(s["photos"]) == 1 and s["photos"][0]["filename"] == live_name,
                timeout=15.0, desc="history=0 后新拍实时入库",
            )
            live_latency = time.monotonic() - t0
            assert live_latency < 10.0, f"新拍入库耗时过长: {live_latency:.2f}s"
            ev = await col.wait(
                lambda m: m.get("type") == "photo_added" and m["data"]["filename"] == live_name,
                timeout=10, desc="新拍 photo_added",
            )
            assert ev["data"]["source"] == "live"
            st3 = await _wait_state(
                client, stack.base,
                lambda s: s["progress"]["phase"] == "done" and s["progress"]["label"] == "新照片已同步",
                timeout=10.0, desc="新拍完成文案",
            )
            photo = st3["photos"][0]
            assert photo["source"] == "live"
            assert [p["filename"] for p in st3["photos"]] == [live_name]
            bp = Path(photo["backup_path"])
            assert bp.is_file(), f"缺少新拍备份文件: {bp}"
            assert stack.backup_dir.resolve() in bp.resolve().parents
            assert photo["size"] == bp.stat().st_size
            assert (photo["width"], photo["height"]) == EXPECTED_SIZE
            with Image.open(bp) as im:
                assert im.size == EXPECTED_SIZE
            dl = await client.get(f"{stack.base}{photo['download_url']}")
            assert dl.status_code == 200 and dl.content == bp.read_bytes()
            th = await client.get(f"{stack.base}{photo['thumb_url']}")
            assert th.status_code == 200 and th.headers["content-type"].startswith("image/jpeg")
        finally:
            await col.close()


def test_history_zero_done_message_then_capture_appears_live(live_stack):
    try:
        asyncio.run(asyncio.wait_for(_scenario_history_zero(live_stack), timeout=30))
    except BaseException:
        _print_stack_logs(live_stack)
        raise


# ---------------------------------------------------------------------------
# 场景 3：仅改 backup_dir 热更新（同 IP/端口）→ 不重连、新拍落新目录、旧照片仍可下载
# ---------------------------------------------------------------------------

async def _scenario_hot_backup_dir(stack, tmp_path: Path) -> None:
    old_dir = stack.backup_dir
    new_dir = tmp_path / "backup_new"
    async with httpx.AsyncClient(timeout=15.0, trust_env=False) as client:
        await _ensure_configured(client, stack)
        st0 = await _get_state(client, stack.base)
        if not st0["photos"]:
            # 单独运行场景 3 时先造一张“旧照片”
            cap0 = await client.post(f"{stack.ctrl}/capture")
            assert cap0.status_code == 200, cap0.text
            old_name = cap0.json()["filename"]
            st0 = await _wait_state(
                client, stack.base, lambda s: any(p["filename"] == old_name for p in s["photos"]),
                timeout=15.0, desc="准备旧照片",
            )
        old_photo = st0["photos"][0]
        old_path = Path(old_photo["backup_path"])
        assert old_path.is_file() and old_dir.resolve() in old_path.resolve().parents
        old_bytes = old_path.read_bytes()
        old_names = {p["filename"] for p in st0["photos"]}
        connected_at0 = st0["status"]["connected_at"]
        assert st0["status"]["state"] == "connected" and connected_at0
        conn_logs0 = sum(1 for l in st0["logs"] if "已连接相机" in l["message"])
        reconn_logs0 = sum(1 for l in st0["logs"] if "正在重新连接相机" in l["message"])

        col = await _open_ws(stack.http_port)
        try:
            snap = col.messages[0]["data"]
            assert snap["status"]["state"] == "connected", snap["status"]
            mock_conn0 = (await client.get(f"{stack.ctrl}/status")).json()["connections"]
            assert mock_conn0 == 2, f"基线 mock 连接数异常: {mock_conn0}"

            # 仅修改 backup_dir，不带 camera_ip / camera_port
            put = await client.put(f"{stack.base}/api/config", json={"backup_dir": str(new_dir)})
            assert put.status_code == 200, put.text
            cfg = put.json()
            assert cfg["camera_ip"] == "127.0.0.1" and cfg["camera_port"] == stack.ptp_port, cfg
            assert Path(cfg["backup_dir_resolved"]) == new_dir.resolve(), cfg

            await col.wait(
                lambda m: m.get("type") == "config" and m["data"].get("backup_dir_resolved") == str(new_dir.resolve()),
                timeout=8, desc="新 backup_dir config 广播",
            )
            log_ev = await col.wait(
                lambda m: m.get("type") == "log" and "本地备份目录已更新" in m["data"].get("message", ""),
                timeout=8, desc="本地备份目录已更新日志",
            )
            assert str(new_dir.resolve()) in log_ev["data"]["message"], log_ev["data"]

            # 观察一段时间：不应发生重连（状态始终 connected、connected_at 不变、无新增“已连接相机”日志）
            await asyncio.sleep(0.8)
            st1 = await _get_state(client, stack.base)
            assert st1["status"]["state"] == "connected", st1["status"]
            assert st1["status"]["connected_at"] == connected_at0, "仅改 backup_dir 却重建了连接"
            assert sum(1 for l in st1["logs"] if "已连接相机" in l["message"]) == conn_logs0
            assert (
                sum(1 for l in st1["logs"] if "正在重新连接相机" in l["message"]) == reconn_logs0
            ), f"仅改 backup_dir 却新增了重连日志: {st1['logs']}"
            bad_status = [
                m["data"] for m in col.messages
                if m.get("type") == "status" and m["data"].get("state") != "connected"
            ]
            assert bad_status == [], f"仅改 backup_dir 触发状态切换（疑似重连）: {bad_status}"
            mock_conn1 = (await client.get(f"{stack.ctrl}/status")).json()["connections"]
            assert mock_conn1 == mock_conn0, f"mock 连接数变化（疑似重连）: {mock_conn0} -> {mock_conn1}"

            # 新拍必须落入新备份目录
            cap = await client.post(f"{stack.ctrl}/capture")
            assert cap.status_code == 200, cap.text
            new_name = cap.json()["filename"]
            st2 = await _wait_state(
                client, stack.base, lambda s: any(p["filename"] == new_name for p in s["photos"]),
                timeout=15.0, desc="新目录新拍入库",
            )
            new_photo = next(p for p in st2["photos"] if p["filename"] == new_name)
            new_path = Path(new_photo["backup_path"])
            assert new_path.is_file(), f"缺少新拍文件: {new_path}"
            assert new_dir.resolve() in new_path.resolve().parents, f"新拍未落入新备份目录: {new_path}"
            assert old_dir.resolve() not in new_path.resolve().parents, f"新拍仍落入旧备份目录: {new_path}"
            assert new_photo["size"] == new_path.stat().st_size
            assert new_photo["source"] == "live"
            with Image.open(new_path) as im:
                assert im.size == EXPECTED_SIZE

            # 旧照片：磁盘原文件未动，仍可经 API 下载
            assert old_path.is_file() and old_path.read_bytes() == old_bytes
            dl = await client.get(f"{stack.base}{old_photo['download_url']}")
            assert dl.status_code == 200 and dl.content == old_bytes
            st3 = await _get_state(client, stack.base)
            assert old_names <= {p["filename"] for p in st3["photos"]}

            # 新配置已持久化且相机地址未变
            saved = json.loads((stack.data_dir / "config.json").read_text(encoding="utf-8"))
            assert saved["backup_dir"] == str(new_dir)
            assert saved["camera_ip"] == "127.0.0.1" and saved["camera_port"] == stack.ptp_port
        finally:
            await col.close()


def test_hot_backup_dir_update_without_reconnect(live_stack, tmp_path):
    try:
        asyncio.run(asyncio.wait_for(_scenario_hot_backup_dir(live_stack, tmp_path), timeout=30))
    except BaseException:
        _print_stack_logs(live_stack)
        raise


# ---------------------------------------------------------------------------
# 场景 4：同会话连续 capture 3 张 → 全部入库、无重复 id/文件、无 .part 残留
# ---------------------------------------------------------------------------

async def _scenario_consecutive_captures(stack) -> None:
    async with httpx.AsyncClient(timeout=20.0, trust_env=False) as client:
        await _ensure_configured(client, stack)
        st0 = await _get_state(client, stack.base)
        conn_at0 = st0["status"]["connected_at"]
        base_ids = {p["id"] for p in st0["photos"]}
        base_names = {p["filename"] for p in st0["photos"]}

        col = await _open_ws(stack.http_port)
        try:
            assert col.messages[0]["data"]["status"]["state"] == "connected"
            names: list[str] = []
            for _ in range(3):
                cap = await client.post(f"{stack.ctrl}/capture")
                assert cap.status_code == 200, cap.text
                names.append(cap.json()["filename"])
            assert len(set(names)) == 3, names

            st1 = await _wait_state(
                client, stack.base,
                lambda s: set(names) <= {p["filename"] for p in s["photos"]},
                timeout=20.0, desc="连续 3 张全部入库",
            )
            del st1
            for n in names:
                await col.wait(
                    lambda m, n=n: m.get("type") == "photo_added" and m["data"]["filename"] == n,
                    timeout=10, desc=f"photo_added {n}",
                )
            st2 = await _wait_state(
                client, stack.base,
                lambda s: s["progress"]["phase"] == "done" and s["progress"]["label"] == "新照片已同步",
                timeout=10.0, desc="连续新拍完成文案",
            )
            assert st2["status"]["state"] == "connected" and st2["status"]["connected_at"] == conn_at0

            photos = st2["photos"]
            new_photos = [p for p in photos if p["filename"] in names]
            assert len(new_photos) == 3, [p["filename"] for p in photos]
            assert len(photos) == len(st0["photos"]) + 3, [p["filename"] for p in photos]
            assert len({p["id"] for p in photos}) == len(photos), f"照片 id 重复: {[p['id'] for p in photos]}"
            assert len({p["filename"] for p in photos}) == len(photos), f"文件名重复: {[p['filename'] for p in photos]}"
            assert len({p["backup_path"] for p in photos}) == len(photos), f"备份路径重复: {[p['backup_path'] for p in photos]}"
            assert base_ids <= {p["id"] for p in photos}
            assert base_names <= {p["filename"] for p in photos}

            for p in new_photos:
                bp = Path(p["backup_path"])
                assert bp.is_file(), f"缺失备份文件: {bp}"
                assert bp.name == p["filename"], f"备份文件名与照片名不一致: {bp.name} != {p['filename']}"
                assert p["size"] == bp.stat().st_size > 0
                assert p["source"] == "live"
                assert (p["width"], p["height"]) == EXPECTED_SIZE
                with Image.open(bp) as im:
                    assert im.size == EXPECTED_SIZE
                dl = await client.get(f"{stack.base}{p['download_url']}")
                assert dl.status_code == 200 and dl.content == bp.read_bytes()
                th = await client.get(f"{stack.base}{p['thumb_url']}")
                assert th.status_code == 200

            added = [m["data"]["filename"] for m in col.messages if m.get("type") == "photo_added"]
            for n in names:
                assert added.count(n) == 1, f"{n} 的 photo_added 次数异常: {added}"

            # 历史记录：无重复 id，记录集合与照片列表一致
            hist = json.loads((stack.data_dir / "synced_history.json").read_text(encoding="utf-8"))
            items = hist["items"]
            assert set(items) == {p["id"] for p in photos}, "synced_history 与照片列表 id 集合不一致"
            for p in new_photos:
                rec = items[p["id"]]
                assert rec["status"] == "active", rec
                assert Path(rec["backup_path"]).resolve() == Path(p["backup_path"]).resolve()

            # 无 .part 残留（整个临时工作区递归检查）
            leftovers = sorted(str(x) for x in stack.tmp.rglob("*.part"))
            assert leftovers == [], f"存在 .part 残留文件: {leftovers}"
        finally:
            await col.close()


def test_consecutive_captures_all_stored_without_duplicates_or_part_files(live_stack):
    try:
        asyncio.run(asyncio.wait_for(_scenario_consecutive_captures(live_stack), timeout=30))
    except BaseException:
        _print_stack_logs(live_stack)
        raise


# ---------------------------------------------------------------------------
# 场景 5：非法 HTTP（坏 JSON、非法配置、未知路由、方法不允许）不破坏运行
# ---------------------------------------------------------------------------

async def _scenario_bad_http(stack, tmp_path: Path) -> None:
    async with httpx.AsyncClient(timeout=15.0, trust_env=False) as client:
        await _ensure_configured(client, stack)
        st0 = await _get_state(client, stack.base)
        assert st0["status"]["state"] == "connected", st0["status"]
        connected_at0 = st0["status"]["connected_at"]
        photo_ids0 = [p["id"] for p in st0["photos"]]
        cfg0 = (await client.get(f"{stack.base}/api/config")).json()
        conn_logs0 = sum(1 for l in st0["logs"] if "已连接相机" in l["message"])
        reconn_logs0 = sum(1 for l in st0["logs"] if "正在重新连接相机" in l["message"])
        bad_file = tmp_path / "not_a_dir.txt"
        bad_file.write_text("x", encoding="utf-8")

        cases = [
            ("PUT", "/api/config", "坏 JSON",
             dict(content=b'{"camera_ip": ', headers={"Content-Type": "application/json"}), (400, 422), "JSON"),
            ("PUT", "/api/config", "JSON 数组而非对象",
             dict(content=b"[1, 2, 3]", headers={"Content-Type": "application/json"}), (400, 422), "请求体"),
            ("PUT", "/api/config", "空请求体",
             dict(content=b"", headers={"Content-Type": "application/json"}), (400, 422), ""),
            ("PUT", "/api/config", "camera_ip 类型错误", dict(json={"camera_ip": 12345}), (400, 422), "camera_ip"),
            ("PUT", "/api/config", "camera_ip 含协议", dict(json={"camera_ip": "http://192.168.1.1"}), (400, 422), "IP"),
            ("PUT", "/api/config", "camera_port 非数字", dict(json={"camera_port": "abc"}), (400, 422), "端口"),
            ("PUT", "/api/config", "camera_port 布尔值", dict(json={"camera_port": True}), (400, 422), "端口"),
            ("PUT", "/api/config", "camera_port 越界", dict(json={"camera_port": 70000}), (400, 422), "端口"),
            ("PUT", "/api/config", "backup_dir 指向文件", dict(json={"backup_dir": str(bad_file)}), (400, 422), "备份"),
            ("PUT", "/api/config", "backup_dir 为空", dict(json={"backup_dir": ""}), (400, 422), "备份目录"),
            ("POST", "/api/photos/zip", "ZIP 坏 JSON",
             dict(content=b"{oops", headers={"Content-Type": "application/json"}), (400, 422), "JSON"),
            ("POST", "/api/photos/zip", "ZIP ids 类型错误", dict(json={"ids": "not-a-list"}), (400, 422), "ids"),
            ("DELETE", "/api/photos", "DELETE 坏 JSON",
             dict(content=b"not-json", headers={"Content-Type": "application/json"}), (400, 422), ""),
            ("GET", "/api/no-such-route", "未知路由", {}, (404,), "不存在"),
            ("POST", "/api/state", "方法不允许", {}, (405,), "方法"),
        ]

        col = await _open_ws(stack.http_port)
        try:
            assert col.messages[0]["data"]["status"]["state"] == "connected"
            for method, path, label, kwargs, allowed, fragment in cases:
                resp = await client.request(method, f"{stack.base}{path}", **kwargs)
                body = resp.text
                assert resp.status_code in allowed, f"[{label}] 状态码 {resp.status_code}: {body[:300]}"
                assert resp.status_code < 500, f"[{label}] 触发 5xx: {body[:300]}"
                try:
                    detail = resp.json().get("detail", "")
                except Exception:
                    detail = ""
                if fragment:
                    assert fragment in str(detail), f"[{label}] detail 不符合预期: {detail!r}"
                health = await client.get(f"{stack.base}/api/health")
                assert health.status_code == 200, f"[{label}] 之后 /api/health 异常: {health.status_code}"

            assert stack.backend.proc.poll() is None, "后端进程在非法 HTTP 后退出"
            st1 = await _get_state(client, stack.base)
            assert st1["status"]["state"] == "connected", st1["status"]
            assert st1["status"]["connected_at"] == connected_at0, "非法请求触发了重连"
            assert [p["id"] for p in st1["photos"]] == photo_ids0, "非法请求改变了照片列表"
            cfg_now = (await client.get(f"{stack.base}/api/config")).json()
            assert cfg_now == cfg0, f"非法请求改写了配置: {cfg0} -> {cfg_now}"
            assert sum(1 for l in st1["logs"] if "已连接相机" in l["message"]) == conn_logs0
            assert (
                sum(1 for l in st1["logs"] if "正在重新连接相机" in l["message"]) == reconn_logs0
            ), f"非法请求新增了重连日志: {st1['logs']}"
            bad_status = [
                m["data"] for m in col.messages
                if m.get("type") == "status" and m["data"].get("state") != "connected"
            ]
            assert bad_status == [], f"非法请求触发了状态切换: {bad_status}"
            cfg_events = [m["data"] for m in col.messages if m.get("type") == "config"]
            assert cfg_events == [], f"非法配置被广播给前端: {cfg_events}"
            saved = json.loads((stack.data_dir / "config.json").read_text(encoding="utf-8"))
            for key in ("camera_ip", "camera_port", "backup_dir"):
                assert saved[key] == cfg0[key], (key, saved[key], cfg0[key])

            # 非法请求之后，正常拍照链路仍然工作
            cap = await client.post(f"{stack.ctrl}/capture")
            assert cap.status_code == 200, cap.text
            name = cap.json()["filename"]
            st2 = await _wait_state(
                client, stack.base, lambda s: any(p["filename"] == name for p in s["photos"]),
                timeout=15.0, desc="非法 HTTP 后新拍仍可入库",
            )
            await col.wait(
                lambda m: m.get("type") == "photo_added" and m["data"]["filename"] == name,
                timeout=10, desc="非法 HTTP 后 photo_added",
            )
            photo = next(p for p in st2["photos"] if p["filename"] == name)
            bp = Path(photo["backup_path"])
            assert bp.is_file() and photo["size"] == bp.stat().st_size
            dl = await client.get(f"{stack.base}{photo['download_url']}")
            assert dl.status_code == 200 and dl.content == bp.read_bytes()
            assert list(stack.tmp.rglob("*.part")) == [], "非法 HTTP 后出现 .part 残留"

            # 后端日志中不得有未处理异常堆栈或 500 响应
            blog = stack.back_log.read_text(encoding="utf-8", errors="replace")
            assert "Traceback" not in blog, _tail(stack.back_log, 60)
            assert '" 500 ' not in blog, _tail(stack.back_log, 60)
        finally:
            await col.close()


def test_invalid_http_requests_do_not_break_running_service(live_stack, tmp_path):
    try:
        asyncio.run(asyncio.wait_for(_scenario_bad_http(live_stack, tmp_path), timeout=30))
    except BaseException:
        _print_stack_logs(live_stack)
        raise


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q", "-p", "no:cacheprovider"]))
