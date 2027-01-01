# KeyMission 170 本地网页管理器

> **项目状态：半成品（WIP，开发中）**。当前版本仅供试用，不建议作为照片的唯一备份。模拟相机已通过端到端和浏览器验证；**KeyMission 170 实机尚未验证**。尼康 Z 7 实机只验证了 Wi‑Fi PTP/IP 握手、存储卡枚举和单张原图下载，网页照片墙、整卡同步和新拍自动同步尚未实测。

这是一个通过 Wi‑Fi 连接尼康相机的本地 Web 应用（FastAPI + PTP/IP + 原生 JS），目标机型是 KeyMission 170。程序设计为倒序同步 SD 卡中未备份的历史照片，并监听 PTP/IP `ObjectAdded` 事件，将完整分辨率的原始文件按日期备份到硬盘，在浏览器中提供预览、下载和管理。

---

## 1. 快速开始

环境要求：Windows 10/11，Python 3.11 及以上（已在 Python 3.12 上实测；`requirements.txt` 解析到的最新依赖要求 Python 3.11+）。服务只监听 `127.0.0.1:8000`，不向局域网暴露。

### 一键启动（Windows）

双击项目根目录的 `start.bat`，它会自动完成：

1. 优先复用项目下的 `.venv`（依赖缺失时自动补装）；否则按 `KM170_PYTHON` → `py -3` → `python` → 常见安装路径（含 miniconda/anaconda）的顺序寻找 Python 3.11+。
2. 完全找不到 Python 时，从 GitHub 下载便携 `uv`，用它准备 Python 3.12 并创建虚拟环境（需要能访问 GitHub；`uv` 存放目录默认 `%LOCALAPPDATA%\KeyMission170\tools`，可用 `KM170_TOOLS` 覆盖）。
3. 安装 `requirements.txt`：默认走 PyPI，失败自动改用清华镜像重试；环境没有 pip 时改用 `uv pip install`。
4. 校验 `KM170_PORT`（非法时回退 8000）后启动服务，探活就绪即自动打开 `http://localhost:8000`；已设置 `KM170_NO_BROWSER` 时不打开。

### 手动启动（一行命令）

```powershell
python -m pip install -r requirements.txt ; python main.py
```

启动后访问 `http://localhost:8000`。也可以用 `uvicorn main:app --host 127.0.0.1 --port 8000`（此方式不会自动打开浏览器）。想换端口：手动启动时设置 `KM170_PORT`（如 `$env:KM170_PORT=8080; python main.py`），`start.bat` 用户同样设置 `KM170_PORT` 即可。

### 连接真实相机

1. 打开 KeyMission 170 的无线功能（相机菜单中启用与智能设备/PC 的 Wi-Fi 连接），在 PC 上连接相机发出的 Wi-Fi 热点。
2. 启动本程序并打开 `http://localhost:8000`。默认相机地址为 `192.168.1.1`，端口 `15740`。
3. 在顶部控制台确认/修改相机 IP 与本地备份目录，点击「保存设置」。相机地址变更会立即重连；首次连接若相机屏幕弹出确认提示，请在相机上允许。
4. 连接成功后自动开始同步：进度条显示 `正在同步历史照片: 15/120`，照片墙实时出现缩略图；之后每次按下相机快门，新原图会插队拉取并实时出现在最前面。
5. 页面的样式与脚本全部内联、不请求任何外部 CDN：相机 Wi-Fi 通常无法访问外网，也不影响页面加载与任何功能。

> 备份目录设置的是**根目录**，原图按拍摄日期自动存入 `<备份目录>/YYYY-MM-DD/<原始文件名>`，保留原文件名；若同日出现重名文件会自动追加 `_1`、`_2` 而不覆盖。默认备份目录为项目下的 `./backup`；相对路径按**项目根目录**解析，也支持 `~` 与环境变量展开。

---

## 2. 项目结构

```
KeyMission170-Manager/
├── main.py              # FastAPI 入口：REST/WebSocket、静态页托管、浏览器延迟打开
├── camera_service.py    # 连接状态机、历史枚举、新拍插队队列、心跳、断线重连、广播
├── storage.py           # 配置/同步历史持久化、去重键、Pillow 缩略图缓存
├── zip_stream.py        # 纯内存流式 ZIP 生成器（ZIP_STORED + data descriptor）
├── ptpip.py             # PTP/IP 协议封装（小端序二进制包、双通道、命令事务、事件）
├── mock_camera.py       # 本地模拟相机（端口 15740、历史照片、定时/控制面新拍、断线模拟）
├── static/
│   └── index.html       # 唯一前端文件：HTML5 + 原生 JS，样式/脚本全部内联（无外部 CDN）
├── tests/
│   └── test_*.py        # pytest 测试套件（共 11 个文件，见下表）
├── requirements.txt     # fastapi、uvicorn[standard]、pillow、websockets
├── start.bat            # 双击即可：复用/构建 .venv → 装依赖（含 uv 兜底）→ 启动并打开浏览器
├── README.md
└── .gitignore
```

测试套件（`python -m pytest tests -q` 一次跑完）：

| 文件 | 主要覆盖 |
|---|---|
| `test_ptpip.py` / `test_ptpip_extra.py` | 协议层：握手、命令事务、畸形包容错、事件通道与 PING/PONG |
| `test_storage_zip.py` | 配置/历史持久化、缩略图、文件名净化、流式 ZIP |
| `test_backend.py` / `test_api_validation.py` | REST API、配置校验、ZIP、删除墓碑（进程内 ASGI） |
| `test_service_state.py` / `test_websocket.py` | 服务状态机、心跳/重连、WS 广播与慢客户端隔离 |
| `test_mock_camera.py` | 模拟相机与 PtpIpClient 互通 |
| `test_security.py` | 安全回归：Host/Origin/Referer 校验、WS 来源校验、安全响应头、请求体上限、备份路径约束、图片白名单、解压炸弹阈值、文件名净化、遗留 `.part` 清理 |
| `test_e2e.py` / `test_e2e_extra.py` | 真实子进程端到端验收（模拟相机 + 后端全流程） |

运行时目录（首次启动自动创建，已加入 `.gitignore`）：

```
data/
├── config.json            # 相机 IP/端口、备份目录、持久化客户端 GUID（32 位 hex）
├── synced_history.json    # 去重与照片记录（active / cache_removed / deleted）
└── thumbs/<id>.jpg        # 缩略图缓存（最长边 640px）
backup/YYYY-MM-DD/...      # 默认原图永久备份目录（可在网页端修改）
```

---

## 3. 功能一览

### 后端

- **PTP/IP 双通道**：Command/Data 通道 + 独立 Event 通道（`Init_Event_Request` 绑定连接号）+ `OpenSession (0x1002)`；`OpenSession` 的 transaction_id 固定为 0，遇到 `SessionAlreadyOpened (0x201E)` 会自动补发 `CloseSession` 后重试（若 `CloseSession` 超时或连接异常，则重建命令/事件两条通道后再重试），主动断开前也会 best-effort `CloseSession (0x1003)` 释放相机上的残留会话。
- **历史同步**：`GetStorageIDs (0x1004)` → 每个存储 `GetObjectHandles (0x1007)` → 句柄去重并**倒序（最新优先）** → `GetObjectInfo (0x1008)` 过滤（PTP 图片格式码命中且扩展名在白名单内；`.MP4/.MOV/.AVI`、`.THM`、`.LRV` 等视频与附属文件一律跳过）→ 用 `synced_history.json` 去重 → 仅拉取未备份项 `GetObject (0x1009)`。单个对象的 `GetObjectInfo`/下载失败（业务错误 `PtpError` 或数据非法 `PtpDataError`，如 `ObjectInfo` 过短）只记警告并跳过该对象，不触发断线重连；连接、帧格式或超时类异常仍会断开重连。
- **新拍实时监听**：Event 通道持续监听 `ObjectAdded (0x4002)`，把句柄放入高优先级队列；下载 worker 每完成一张都先清空新拍队列，实现“新拍插队优先于历史同步”。
- **永久备份 + 缩略图**：原图流式写入 `备份根目录/YYYY-MM-DD/原名.part`（字节数与 ObjectInfo 不符按失败处理并清理；启动时清理日期目录下遗留的 `*.part`）；缩略图在 `.part` 阶段由后台线程用 Pillow 生成（640px 缓存），再原子改名为正式原图并写入同步历史，照片墙秒开、不加载几十 MB 原图。入库失败或取消时，记录未落库则清理原图与缩略图，避免孤儿文件（重连重下仍用原文件名，不产生 `_1` 重复；同日重名仍追加 `_1`、`_2`）；取消保存时等待写盘线程结束，已写入则记录与文件保留、未写入则回滚，内存与磁盘一致。
- **心跳与断线重连**：独立协程每 12 秒（默认，限制在 10~15 秒，可用 `KM170_HEARTBEAT_INTERVAL` 调整）调用 `GetDeviceInfo (0x1001)` 防止相机 Wi-Fi 休眠；断线后按 2s→5s 退避自动重连（可被手动重连立即打断），重连后重新枚举，仅补齐未备份项，实现断点续传。断线或停止服务后 `last_heartbeat` 清空为 `null`；启停由生命周期锁串行化，并发启停或清理期间停止也不残留后台任务、旧会话或相机连接。
- **实时推送**：`/ws` WebSocket 推送 `snapshot / status / progress / photo_added / photos_removed / config / log`（日志仅保留最近 100 条）。广播队列与每个客户端的发送队列各自独立：单条发送超过 3 秒即移除该客户端，不阻塞其他客户端；队列积压时丢弃最旧消息保留最新（短暂积压不误踢）；客户端被移除时主动关闭其连接。
- **流式 ZIP**：`POST /api/photos/zip` 使用 `zip_stream.py` 逐块（256KiB）产出 ZIP 字节，CRC32 边读边算、data descriptor 回填，不在内存或磁盘生成整包副本；条目数超过 65535 或总大小达到 4GB（未启用 ZIP64）时直接返回 400。
- **删除语义（墓碑去重）**：仅移除网页预览缓存时保留原图，记录标记 `cache_removed`；同时删除硬盘备份时删除原图并标记 `deleted`。两种记录都保留在 `synced_history.json` 里作为墓碑，**下次重连不会再把已移除的照片自动下载回来**。删除先落盘墓碑再删文件：墓碑落盘失败则不改记录状态、不删任何文件并报错（不广播移除事件）；删除备份原图失败时该张恢复为 `active`（并列入 `failed`）后二次落盘，避免“列表已移除但原图还在”。

### 前端（`http://localhost:8000`）

- 顶部控制台：连接状态胶囊（已连接/连接中/重连中/未连接）、相机名称与 IP、最近心跳/连接时间/错误信息、同步进度条（确定百分比、不确定动画、完成态）、相机 IP/端口/备份目录配置表单（保存即时生效并持久化，显示解析后的绝对路径）、手动重连、主题切换（跟随系统 → 浅色 → 深色循环，记忆到 `localStorage`）。
- 照片墙：按拍摄时间倒序瀑布流，缩略图懒加载 + 淡入 + 失败占位，选择框，新拍实时置顶高亮（“新拍”徽标），数量/总大小与已选摘要。
- 多选与批量：全选/取消全选、已选计数，批量打包下载 ZIP（根据响应文件名保存）。
- 灯箱：大图预览（原图内联加载）、左右/键盘切换、元数据（文件名、拍摄时间、分辨率、大小、本地备份路径 + 一键复制、来源、入库时间）、单张下载、移除。
- 统一删除确认弹窗：默认安全选项 A「仅移除网页预览缓存（保留硬盘备份）」或警示选项 B「同时删除硬盘备份文件（不可恢复）」；支持移除所选、清空列表、灯箱单张移除。
- 可访问性与健壮性：键盘操作、焦点管理、`aria-*`、toast 反馈、按钮忙碌禁用；WebSocket 断线自动重连并以 snapshot 幂等重建（重连期间顶部横幅提示“本地服务重连中”）；所有后端字符串仅以 `textContent` 写入 DOM，杜绝 XSS。

---

## 4. 无真机时的模拟器联调

`mock_camera.py` 在 `127.0.0.1:15740` 模拟 KeyMission 170：在内存中生成真实 JPEG 历史照片，并附带 1 个假 `.MP4` 和 1 个 `.THM` 用来验证过滤；可按固定间隔自动“新拍”，也可通过 HTTP 控制面（默认端口 `15741`）立即触发。

需要两个终端（都使用同一个 Python 环境）：

```powershell
# 终端 1：模拟相机（历史 8 张，每 15 秒自动新拍一张；控制面 15741）
python mock_camera.py --history 8 --interval 15 --control-port 15741

# 终端 2：启动网页管理器
python main.py
```

打开 `http://localhost:8000`，把相机 IP 改成 `127.0.0.1`、端口保持 `15740`，点击「保存设置」即可看到历史照片自动同步。控制面命令：

```powershell
# 立即触发一张新拍（等同于按下快门，返回 handle/filename/capture_date/size）
Invoke-RestMethod -Method Post http://127.0.0.1:15741/capture

# 模拟相机断电/断 Wi-Fi（验证自动重连与断点续传，返回 {"dropped": n}）
Invoke-RestMethod -Method Post http://127.0.0.1:15741/disconnect

# 查看模拟器状态（连接数、已发事件数、GetDeviceInfo 计数、对象列表）
Invoke-RestMethod http://127.0.0.1:15741/status
```

常用参数：`--history N` 历史照片数（默认 8）、`--interval S` 自动新拍间隔秒数（默认 15，0 关闭）、`--chunk-size`/`--chunk-delay-ms` 限速分块（验证新拍插队）、`--width/--height` 模拟分辨率（默认 1600×1200）、`--host/--port` 监听地址、`--control-port` 控制面端口、`--no-control` 关闭控制面。

运行自动化测试（先安装 `requirements.txt` 的运行依赖，再安装仅测试用的 `pytest` 与 `httpx`；测试还会直接使用 `websockets`（`>=15.0`）与 Pillow）：

```powershell
python -m pip install -r requirements.txt pytest httpx
python -m pytest tests -q
```

> 本机若开着系统代理，请注意别让回环流量走代理：测试代码（含 e2e 子进程测试）已统一使用 `httpx` 的 `trust_env=False` 与 `websockets.connect(..., proxy=None)` 直连 127.0.0.1，手动探活时也建议对 `127.0.0.1` 放行。

---

## 5. REST 与 WebSocket 接口摘要

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 单页前端 `static/index.html`（`Cache-Control: no-cache`） |
| GET | `/favicon.ico` | 返回 204（页面图标为内联 SVG） |
| GET | `/api/health` | 健康检查 `{"ok": true}` |
| GET | `/api/state` | `{status, progress, photos, config, logs}` 全量状态（与 WS `snapshot` 同形） |
| GET | `/api/config` | 公开配置（`camera_ip`, `camera_port`, `backup_dir`, `backup_dir_resolved`） |
| PUT | `/api/config` | body `{"camera_ip"?, "camera_port"?, "backup_dir"?}`：校验并持久化；并发保存请求串行处理，仅按实际变化记日志/重连（相同配置的并发提交不会重复重连）；相机地址变更立即重连，备份目录对后续下载生效 |
| POST | `/api/camera/reconnect` | 立即断开并重连相机，返回 `{"ok": true}` |
| GET | `/api/photos` | `{"photos": [...]}` 当前照片墙列表（倒序） |
| GET | `/api/photos/{id}/thumb` | 缩略图 JPEG |
| GET | `/api/photos/{id}/file` | 原图内联（灯箱用；仅白名单图片扩展名按图片类型内联，其他扩展名按附件下载） |
| GET | `/api/photos/{id}/download` | 原图附件下载 |
| POST | `/api/photos/zip` | body `{"ids": [...]}`，流式返回 ZIP；空列表 400、原图全缺失 404、总大小达到 4GB 或超过 65535 张 400 |
| DELETE | `/api/photos` | body `{"ids": [...] \| null, "delete_backup": false}`；`ids` 为 `null`/省略表示清空列表；返回 `removed / backups_deleted / backups_missing / kept_backups / failed` |
| WS | `/ws` | 连接即发 `snapshot`；随后推送 `status / progress / photo_added / photos_removed / config / log` 事件 |

所有错误响应统一为 `{"detail": "中文信息"}`；请求体不是合法 JSON 或字段无效时返回 422，请求体超过 1MiB 返回 413。缩略图与原图端点（`/thumb`、`/file`、`/download`）在检查通过后、开始发送前若文件被并发删除（如同时执行删除备份），返回 404 中文 `detail` 而非 500。`status.state` 取值：`disconnected`、`connecting`、`connected`、`reconnecting`。`progress.phase` 取值：`idle`、`enumerating`、`history`、`live`、`done`；`label` 为后端下发的中文文案（如 `正在同步历史照片: 15/120`、`正在拉取新照片…`、`历史照片同步完成`、`相机内照片均已备份`）。

**访问限制**：仅允许通过 `localhost` / `127.0.0.1` / `[::1]` 访问（其他 `Host` 返回 400，防 DNS rebinding）；所有写接口（`POST / PUT / DELETE`）与 `/ws` 在携带 `Origin` / `Referer` 时要求与本站同源，跨站来源返回 403；所有响应附带 `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer` 与 `Content-Security-Policy`；不暴露 `/docs`、`/redoc`、`/openapi.json`（均 404）。

---

## 6. PTP/IP 实现要点（小端序）

`ptpip.py` 内每个 `struct.pack/unpack` 都有偏移与字节序注释，核心约定：

- 所有多字节整数均为 **Little-Endian**（`<`）；基础包头为 `length(u32) + type(u32)`，`length` 包含 8 字节头；包长合法范围 8 字节~64MiB，超限或包类型非法立即按连接错误断开。
- 包类型：`1 Init_Command_Request`、`2 Init_Command_Ack`、`3 Init_Event_Request`、`4 Init_Event_Ack`、`5 Init_Fail`、`6 Command Request`、`7 Command Response`、`8 Event`、`9 Start Data Packet`、`10 Data Packet`、`11 Cancel Transaction`、`12 End Data Packet`、`13 Ping`、`14 Pong`。
- `Init_Command_Request`：`GUID[16]` + 以 `\x00\x00` 结尾的 UTF-16LE 友好名（**无长度前缀**）+ `protocol_version(u32 = 0x00010000)`。客户端 GUID 首次启动随机生成，以 32 位 hex 保存在 `data/config.json`，之后保持不变（内容损坏时自动重建）。
- `Command Request` 固定 38 字节：`data_phase(u32) + opcode(u16) + transaction_id(u32) + 5×param(u32)`；`data_phase=1` 表示数据从相机返回或无数据，`2` 表示数据发往相机。`OpenSession` 的 transaction_id 固定为 0，后续命令从 1 递增。
- 数据返回流程：`Command(6)` → `Start Data(9, 含 64 位总长，可为全 0xFF 表示未知)` → 若干 `Data(10)` → `End Data(12)` → `Response(7, response_code(u16)+transaction_id(u32)+params)`；客户端兼容缺失 Start、未知总长、transaction_id 不匹配的杂散包（记日志忽略）、命令通道混入 Event 等变体，最终以 `response_code=0x2001` 且字节数校验一致为准。
- Event 通道收到 `Ping(13)` 自动回 `Pong(14)`（命令通道收到 `Ping` 同样回 `Pong`）；事件回调由独立分发任务按到达顺序调用，支持同步或 async，回调异常只记日志、不阻塞读取循环与 `Pong` 回应。
- 关键操作码：`GetDeviceInfo 0x1001`、`OpenSession 0x1002`、`CloseSession 0x1003`、`GetStorageIDs 0x1004`、`GetObjectHandles 0x1007`、`GetObjectInfo 0x1008`、`GetObject 0x1009`；事件 `ObjectAdded 0x4002`。
- `ObjectInfo` 为 52 字节固定字段（含 `ImageBitDepth`）后接 4 个 PTP String（首字节为 UTF-16LE 码元数，随后 `N×2` 字节），文件名从偏移 53 开始；固定部分不足 52 字节等单个对象数据非法抛 `PtpDataError`，只跳过该对象并记警告，不触发断线重连。
- 异常层级：`PtpIpError` 为基类；`PtpConnectionError`（EOF、帧长度/类型非法、网络读写失败）及其子类 `PtpTimeoutError`（超时）为连接层错误，会触发断开重连；`PtpDataError`（如 `ObjectInfo` 过短）只跳过当前对象并记警告；`PtpError`（非 `0x2001` 响应码）为协议层业务错误，单个对象读取/下载失败跳过该张，枚举列表或心跳失败则结束会话并重连。
- 防护上限：非流式事务在内存中累计的数据 ≤64MiB；`GetObject` 流式下载单个对象 ≤1GiB，超出即按连接错误中止（防恶意/异常相机耗尽内存）。

---

## 7. 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `KM170_DATA_DIR` | `<项目>/data` | 配置、同步历史、缩略图缓存目录 |
| `KM170_PORT` | `8000` | 网页服务端口（仅监听 `127.0.0.1`；`main.py` 与 `start.bat` 都会在非法时回退 8000） |
| `KM170_HEARTBEAT_INTERVAL` | `12` | 心跳间隔秒数，自动限制在 10~15，非法值使用默认 |
| `KM170_NO_BROWSER` | 未设置 | 设为任意非空值时不自动打开浏览器（`start.bat` 与 `main.py` 判定一致；设为 `0` 也算设置） |
| `KM170_OPEN_BROWSER` | 未设置 | 设为 `1` 时 `main.py` 在服务就绪后自动打开浏览器（`start.bat` 未设 `KM170_NO_BROWSER` 时会自动置 1） |
| `KM170_VENV` | `<项目>/.venv` | `start.bat` 使用的虚拟环境目录（可选） |
| `KM170_PYTHON` | 自动查找 | `start.bat` 优先尝试的 Python 3.11+ 解释器（可选） |
| `KM170_TOOLS` | `%LOCALAPPDATA%\KeyMission170\tools` | `start.bat` 存放便携 `uv` 的目录（找不到 Python 或 pip 时使用，可选） |

---

## 8. 已知边界与实机排查建议

- **实机兼容性**：KeyMission 170 尚未做实机验证。尼康 Z 7 已在 `192.168.1.1:15740` 完成握手、存储卡枚举和单张原图下载；网页展示、整卡同步和新拍自动同步仍待验证。测试原图为 8256 × 5504，超过当前约 4000 万像素的缩略图上限，原图可下载，但可能没有缩略图。排查连接时先确认 PC 已连接相机热点并走直连路由，再检查端口是否可达（`Test-NetConnection 192.168.1.1 -Port 15740`）；协议异常可查看 `km170.ptpip` 日志。
- **仅拉取不删除相机文件**：本工具不会在相机 SD 卡上删除或改写任何内容，也不提供远程快门控制；按快门请使用相机本体。
- **首次连接较慢或偶发失败**：相机 Wi-Fi 刚建立时可能尚未就绪，程序会按 2s→5s 退避自动重连，也可点「立即重连」。
- **ZIP 批量下载**：浏览器端通过 `fetch` 接收 ZIP 流后触发保存，选中大量高分辨率原图时会占用相应浏览器内存；ZIP 未启用 ZIP64，单次打包需小于 4GB 且不超过 65535 张（超限服务端直接返回 400，请分批下载）。
- **墓碑去重**：从网页列表移除（两种模式）或删除备份后，该照片不会在下次重连时被重新同步；若确需重新拉取，可在停止程序后从 `data/synced_history.json` 中删除对应记录再启动。
- **未安装 Python 时的自动引导**：`start.bat` 会从 GitHub 下载便携 `uv`，需要网络；若网络不可达，请手动安装 Python 3.11+ 后重试。
- **本机安全边界**：服务只监听 `127.0.0.1`；已校验 `Host`（仅 `127.0.0.1` / `localhost` / `[::1]`）并对写接口与 `/ws` 做同源 `Origin`/`Referer` 校验，跨站页面无法连接 WebSocket 或触发重连/改配置/删除；请求体上限 1MiB，统一附带安全响应头，已关闭 `/docs` 等文档端点；缩略图/原图文件在检查后被并发删除时返回 404 而非 500，不泄露内部错误。仍请不要改为监听 `0.0.0.0` 或做端口转发；`data/config.json` 与 `data/synced_history.json` 含本机绝对路径等信息，请勿外传。
- **备份路径与删除范围**：备份目录不能设为磁盘根目录（如 `E:\`）或 Windows / Program Files 等系统目录；原图读取、打包与“同时删除硬盘备份”只作用于当前及历史配置过的备份根目录内部，被篡改的历史记录即使指向外部文件也会被拒绝（按缺失处理，不删除外部文件）。`/api/photos/{id}/file` 仅对白名单图片扩展名按图片类型内联返回，其他扩展名一律按二进制附件下载。
- **极端图片与恶意相机**：缩略图使用 Pillow 并设置像素上限（约 4000 万像素），超过时跳过缩略图生成而不占用大量内存（尺寸探测失败只降级为无宽高，不影响照片入库）；PTP/IP 非流式事务内存累积上限 64MiB、单个 `GetObject` 流式下载上限 1GiB，超出即中止并按连接错误重连。
