"""纯内存流式 ZIP 生成器（ZIP_STORED + Data Descriptor，不实现 ZIP64）。

只依赖标准库：按 256KiB 块边读边 yield，不会把源文件整体读入内存，也不在磁盘写临时文件。
输出可被 Python zipfile、Windows 资源管理器等标准解压工具直接打开。

对外只暴露一个函数：

    stream_zip(entries: Iterable[tuple[str, Path, float | None]]) -> Iterator[bytes]

每个条目为 (ZIP 内路径, 源文件路径, mtime 或 None)。mtime 为 Unix 时间戳（秒），
None 表示使用当前时间；DOS 时间/日期按本地时区换算。
"""

from __future__ import annotations

import math
import os
import re
import struct
import time
import zlib
from collections.abc import Iterable, Iterator
from pathlib import Path

__all__ = ["stream_zip"]

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

# 本地文件头签名 "PK\x03\x04"（小端 0x04034B50）
SIG_LOCAL_FILE_HEADER = 0x04034B50
# Data Descriptor 签名 "PK\x07\x08"（小端 0x08074B50）
SIG_DATA_DESCRIPTOR = 0x08074B50
# 中央目录文件头签名 "PK\x01\x02"（小端 0x02014B50）
SIG_CENTRAL_DIRECTORY = 0x02014B50
# 中央目录结束记录签名 "PK\x05\x06"（小端 0x06054B50）
SIG_END_OF_CENTRAL_DIR = 0x06054B50

# 通用位标志：bit 3（0x0008，CRC 与大小写在 Data Descriptor 中）+ bit 11（0x0800，文件名为 UTF-8）
FLAGS = 0x0808
METHOD_STORED = 0
# version made by：高字节 0 = MS-DOS/FAT 宿主（资源管理器最兼容），低字节 20 = ZIP 2.0
MADE_BY_DOS_V20 = (0 << 8) | 20
# version needed to extract：2.0（支持数据描述符）
VERSION_NEEDED = 20
# 外部文件属性低字节（MS-DOS 属性位）：0x20 = 普通归档文件
EXTERNAL_ATTR_DOS_ARCHIVE = 0x20

# 文件数据分块大小：256KiB
CHUNK_SIZE = 256 * 1024
# 非 ZIP64 上限：所有 u32 字段必须严格小于 0xFFFFFFFF；条目数上限为 u16（65535）
MAX_U32 = 0xFFFFFFFF
MAX_ENTRIES = 0xFFFF
# 用于 CRC 掩码的固定 32 位掩码（与上限常量分开，避免被误改）
_U32_MASK = 0xFFFFFFFF

# 本地文件头：固定 30 字节 + 文件名，小端 "<"：
#   0  I  签名 0x04034B50
#   4  H  解压所需版本 (20)
#   6  H  通用位标志 (0x0808)
#   8  H  压缩方法 (0 = 存储)
#  10  H  最后修改时间（DOS 格式）
#  12  H  最后修改日期（DOS 格式）
#  14  I  CRC-32（使用 Data Descriptor 时写 0）
#  18  I  压缩后大小（写 0）
#  22  I  未压缩大小（写 0）
#  26  H  文件名长度
#  28  H  扩展字段长度 (0)
_LOCAL_HEADER = struct.Struct("<IHHHHHIIIHH")
# Data Descriptor：16 字节，小端 "<I"：
#   0  I  签名 0x08074B50（"PK\x07\x08"）
#   4  I  CRC-32
#   8  I  压缩后大小（存储模式下等于未压缩大小）
#  12  I  未压缩大小
_DESCRIPTOR = struct.Struct("<IIII")
# 中央目录文件头：固定 46 字节 + 文件名，小端 "<"：
#   0  I  签名 0x02014B50
#   4  H  创建版本（高字节 = 宿主系统 0=MS-DOS，低字节 = 20）
#   6  H  解压所需版本 (20)
#   8  H  通用位标志 (0x0808)
#  10  H  压缩方法 (0)
#  12  H  最后修改时间（DOS 格式）
#  14  H  最后修改日期（DOS 格式）
#  16  I  CRC-32
#  20  I  压缩后大小
#  24  I  未压缩大小
#  28  H  文件名长度
#  30  H  扩展字段长度 (0)
#  32  H  文件注释长度 (0)
#  34  H  起始磁盘号 (0)
#  36  H  内部文件属性 (0)
#  38  I  外部文件属性（低字节为 MS-DOS 属性：0x20 归档）
#  42  I  本地文件头相对整个 ZIP 起始的偏移
_CENTRAL_HEADER = struct.Struct("<IHHHHHHIIIHHHHHII")
# EOCD：22 字节，小端 "<"：
#   0  I  签名 0x06054B50
#   4  H  当前磁盘号 (0)
#   6  H  中央目录起始磁盘号 (0)
#   8  H  本磁盘上的条目数
#  10  H  总条目数
#  12  I  中央目录大小（字节）
#  16  I  中央目录起始偏移（字节）
#  20  H  注释长度 (0)
_EOCD = struct.Struct("<IHHHHIIH")

assert _LOCAL_HEADER.size == 30
assert _DESCRIPTOR.size == 16
assert _CENTRAL_HEADER.size == 46
assert _EOCD.size == 22

# 路径段切分：同时把 "/" 与 "\" 当作分隔符（Windows 资源管理器解压时也会把 "\" 当分隔符）
_PATH_SEP_RE = re.compile(r"[/\\]")


def _validate_name(name: str) -> bytes:
    """校验 ZIP 内路径并编码为 UTF-8；不安全或非法路径抛 ValueError。"""
    if not isinstance(name, str) or not name:
        raise ValueError("ZIP 条目文件名不能为空")
    if "\x00" in name:
        raise ValueError("ZIP 条目文件名不能包含空字符")
    # 绝对路径（以 / 或 \ 开头）一律拒绝
    if name[0] in "/\\":
        raise ValueError(f"ZIP 条目文件名不能以路径分隔符开头: {name!r}")
    # ".." 路径段检查（包含 "a/../b"、".."、"a\\..\\b" 等写法）
    segments = _PATH_SEP_RE.split(name)
    if ".." in segments:
        raise ValueError(f"ZIP 条目文件名不能包含 '..' 路径段: {name!r}")
    # 首个路径段含冒号（如 "C:foo"、"C:/foo"）在 Windows 上会被当作盘符路径，拒绝
    if ":" in segments[0]:
        raise ValueError(f"ZIP 条目文件名不能包含盘符: {name!r}")
    encoded = name.encode("utf-8")
    if len(encoded) > 0xFFFF:
        raise ValueError("ZIP 条目文件名 UTF-8 编码后超过 65535 字节")
    return encoded


def _dos_datetime(mtime: float | None) -> tuple[int, int]:
    """把 Unix 时间戳（秒）按本地时区转为 DOS 时间/日期，返回 (dos_time, dos_date)。

    年份早于 1980 时钳制到 1980-01-01 00:00:00；晚于 2107 时钳制到 2107-12-31 23:59:58
    （DOS 年份字段只有 7 位）。mtime 为 None 或无法转换时使用当前本地时间。
    """
    if mtime is None:
        mtime = time.time()
    try:
        ts = float(mtime)
    except (TypeError, ValueError):
        ts = time.time()
    if math.isnan(ts):
        ts = time.time()
    if ts < 0:
        # 负时间戳早于 1970 年（必然早于 DOS 日期起点 1980 年）：直接钳制，
        # 同时避开 Windows 上 time.localtime 对负值可能抛 OSError 的平台差异
        return 0, (1 << 5) | 1
    try:
        tm = time.localtime(ts)
    except (OverflowError, OSError, ValueError):
        # 时间戳超出平台可表示范围（含 +inf）：按“过晚”钳制到 DOS 最大值
        tm = time.struct_time((2107, 12, 31, 23, 59, 58, 0, 0, -1))

    if tm.tm_year < 1980:
        # DOS 日期起点为 1980-01-01 00:00:00：月=1、日=1，时间=0
        return 0, (1 << 5) | 1
    if tm.tm_year > 2107:
        return (23 << 11) | (59 << 5) | (58 // 2), ((2107 - 1980) << 9) | (12 << 5) | 31

    # DOS 日期（u16）：位 15..9 = 年份-1980（7 位），位 8..5 = 月，位 4..0 = 日
    dos_date = ((tm.tm_year - 1980) << 9) | (tm.tm_mon << 5) | tm.tm_mday
    # DOS 时间（u16）：位 15..11 = 时，位 10..5 = 分，位 4..0 = 秒/2（精度 2 秒）
    dos_time = (tm.tm_hour << 11) | (tm.tm_min << 5) | (tm.tm_sec // 2)
    return dos_time, dos_date


def _ensure_limits(total_size: int, file_size: int, start_offset: int, name_len: int) -> None:
    """写入条目之前的非 ZIP64 容量校验。

    单文件大小、累计数据量、整体输出长度（含头部/Descriptor/中央目录）都必须严格小于
    0xFFFFFFFF，否则抛 ValueError（不做 ZIP64）。
    """
    if file_size >= MAX_U32:
        raise ValueError(f"单个文件大小 {file_size} 字节达到 4GB 上限（未实现 ZIP64）")
    if total_size + file_size >= MAX_U32:
        raise ValueError("ZIP 内文件总大小达到 4GB 上限（未实现 ZIP64）")
    # 预估写完本条目后的 ZIP 总长度：
    # 本地头(30) + 文件名 + 数据 + Data Descriptor(16) + 中央目录项(46) + 文件名
    projected = (
        start_offset
        + _LOCAL_HEADER.size
        + name_len
        + file_size
        + _DESCRIPTOR.size
        + _CENTRAL_HEADER.size
        + name_len
    )
    if projected >= MAX_U32:
        raise ValueError("ZIP 整体输出大小（含头部与中央目录）达到 4GB 上限（未实现 ZIP64）")


def stream_zip(entries: Iterable[tuple[str, Path, float | None]]) -> Iterator[bytes]:
    """把 entries 流式生成为 ZIP 字节块（ZIP_STORED，UTF-8 文件名，Data Descriptor）。

    参数:
        entries: 可迭代对象，元素为 (arcname, path, mtime)：
            - arcname: ZIP 内路径，以 "/" 分隔，UTF-8 编码；不得为空、含 ".." 路径段或以 "/" 开头；
            - path: 源文件路径（Path 或 str）；
            - mtime: Unix 时间戳（秒）或 None（None 用当前时间）。
    生成:
        bytes 块：每个条目的本地头 + 文件数据块（≤256KiB）+ Data Descriptor；
        全部条目结束后一次性 yield 中央目录 + EOCD。
    异常:
        ValueError: 文件名非法、条目数 > 65535、单文件或总大小（或整体输出）达到 0xFFFFFFFF；
        FileNotFoundError: 源文件不存在（自然抛出）；
        其他 OSError: 读取源文件失败时自然抛出，生成器随之中止（已打开的文件句柄会被关闭）。
    """
    offset = 0  # 已 yield 的总字节数 = 下一个本地文件头的偏移
    total_size = 0  # 已写入条目的未压缩字节总数（存储模式下等于压缩后总数）
    count = 0  # 已写入条目数
    central_records: list[bytes] = []
    central_size = 0  # 中央目录总字节数（不含 EOCD）

    for name, path, mtime in entries:
        if count >= MAX_ENTRIES:
            raise ValueError(f"ZIP 条目数超过上限 {MAX_ENTRIES}（未实现 ZIP64）")
        name_bytes = _validate_name(name)
        name_len = len(name_bytes)
        dos_time, dos_date = _dos_datetime(mtime)
        local_header_offset = offset

        # 先打开源文件：不存在时让 FileNotFoundError 自然抛出；
        # with 保证正常结束、读取异常或生成器被提前 close() 时都会关闭文件句柄
        with open(path, "rb") as fh:
            file_size = os.fstat(fh.fileno()).st_size
            _ensure_limits(total_size, file_size, local_header_offset, name_len)

            # 本地文件头：crc32 / 压缩后大小 / 未压缩大小先写 0，真实值放在数据后的 Data Descriptor
            header = _LOCAL_HEADER.pack(
                SIG_LOCAL_FILE_HEADER,
                VERSION_NEEDED,
                FLAGS,
                METHOD_STORED,
                dos_time,
                dos_date,
                0,  # CRC-32 占位 0
                0,  # 压缩后大小占位 0
                0,  # 未压缩大小占位 0
                name_len,  # 文件名长度
                0,  # 扩展字段长度
            )
            yield header + name_bytes
            offset += _LOCAL_HEADER.size + name_len

            crc = 0
            size = 0
            # 按 256KiB 分块读取并 yield，用 zlib.crc32 流式计算 CRC-32；不整体读入内存
            while True:
                chunk = fh.read(CHUNK_SIZE)
                if not chunk:
                    break
                new_size = size + len(chunk)
                # 文件在读取期间变大时，按实际读到的字节数再次校验 4GB 上限（u32 溢出保护）
                if (
                    new_size >= MAX_U32
                    or total_size + new_size >= MAX_U32
                    or offset + len(chunk) >= MAX_U32
                ):
                    raise ValueError("ZIP 输出达到 4GB 上限（未实现 ZIP64）")
                crc = zlib.crc32(chunk, crc)
                size = new_size
                offset += len(chunk)
                yield chunk
            # 空文件：上面循环一次都不执行，crc=0、size=0，直接写 Data Descriptor

        # 文件已关闭。Data Descriptor：签名 0x08074B50 + crc32 + csize + usize（u32 小端）
        # 存储模式（method 0）下压缩后大小 == 未压缩大小 == 实际读到的 size
        descriptor = _DESCRIPTOR.pack(SIG_DATA_DESCRIPTOR, crc & _U32_MASK, size, size)
        yield descriptor
        offset += _DESCRIPTOR.size

        # 中央目录项：记录本地头偏移与真实 crc/大小（zipfile 与资源管理器均以中央目录为准）
        cd_record = (
            _CENTRAL_HEADER.pack(
                SIG_CENTRAL_DIRECTORY,
                MADE_BY_DOS_V20,  # version made by：宿主 0=MS-DOS，版本 2.0
                VERSION_NEEDED,  # version needed to extract
                FLAGS,  # 通用位标志 0x0808
                METHOD_STORED,  # 压缩方法 0 = 存储
                dos_time,  # 最后修改时间
                dos_date,  # 最后修改日期
                crc & _U32_MASK,  # CRC-32
                size,  # 压缩后大小
                size,  # 未压缩大小
                name_len,  # 文件名长度
                0,  # 扩展字段长度
                0,  # 文件注释长度
                0,  # 起始磁盘号
                0,  # 内部文件属性
                EXTERNAL_ATTR_DOS_ARCHIVE,  # 外部文件属性：MS-DOS 归档位
                local_header_offset,  # 本地文件头偏移（u32）
            )
            + name_bytes
        )
        central_records.append(cd_record)
        central_size += len(cd_record)
        total_size += size
        count += 1

    # 全部条目遍历完毕：一次性 yield 中央目录 + EOCD。
    # EOCD 的中央目录偏移 = 所有本地条目（本地头 + 文件名 + 数据 + Descriptor）的总长度，即 offset
    eocd = _EOCD.pack(
        SIG_END_OF_CENTRAL_DIR,
        0,  # 当前磁盘号
        0,  # 中央目录起始磁盘号
        count,  # 本磁盘上的条目数
        count,  # 总条目数
        central_size,  # 中央目录大小
        offset,  # 中央目录起始偏移
        0,  # 注释长度
    )
    central_records.append(eocd)
    yield b"".join(central_records)
