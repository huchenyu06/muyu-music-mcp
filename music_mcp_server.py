#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
木俞 · 云端音乐解析 MCP 服务
================================

作用：连上小智云端的 MCP 接入点，提供一个 `resolve_music_url` 工具。
LLM 收到"播放青花瓷"这类指令时，先调本工具拿到可播放的 HTTP 直链和参数，
再调用设备端工具 self.online_music.play_music(url, song, artist) 真正出声。

设计要点：
- 单文件、零第三方框架依赖（只用标准库 + websockets）
- WebSocket 上跑纯 JSON-RPC 2.0（官方 mcp_pipe.py 也是逐行透传，无额外包装）
- 断线自动重连（指数退避）
- 音源：网易云公开接口，返回 HTTP 明文直链（设备端 C3 可直连，免 TLS）
- 工具返回值 < 1024 字节，符合小智设备端限制
- 缓存 + 预取：海外节点访问国内 CDN 下载 MP3 很慢（冷启动瓶颈），而转码极快
  （600x+ 实时）。因此在 resolve_music_url 阶段就后台预下载 MP3 到本地缓存；
  设备请求 /pcm 时直接读本地缓存转码，秒开且供给稳定。缓存体积小的 MP3
  （~3MB/首）而非 PCM（~9MB/首），磁盘更省。

环境变量：
- MCP_ENDPOINT      必填，小智控制台的 wss://api.xiaozhi.me/mcp/?token=... 接入点
- MUSIC_BR          可选，比特率，默认 128000
- PUBLIC_BASE_URL   可选，设备可访问的公网根地址；留空则用内置默认域名
- CACHE_MAX_MB      可选，缓存总大小上限，默认 24 MB（容器磁盘紧张）
- LOG_LEVEL         可选，默认 INFO

运行：
    pip install websockets
    export MCP_ENDPOINT='wss://api.xiaozhi.me/mcp/?token=你的token'
    python music_mcp_server.py
"""

import asyncio
import hashlib
import json
import logging
import os
import random
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Optional

try:
    import websockets
except ImportError:
    sys.stderr.write(
        "缺少依赖 websockets，请先运行: pip install websockets\n"
    )
    raise

LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("MusicMcp")

MCP_ENDPOINT = os.environ.get("MCP_ENDPOINT", "").strip()
MUSIC_BR = os.environ.get("MUSIC_BR", "128000").strip()

# 云端转码：把 MP3 转成设备端可直接流式播放的裸 PCM。
# PUBLIC_BASE_URL 填容器的公网可访问地址（含端口），例如 http://123.45.67.89:10000
# 设备端拿到的 play URL 就是 <PUBLIC_BASE_URL>/pcm?q=<歌名>。
PUBLIC_BASE_URL = (
    os.environ.get("PUBLIC_BASE_URL", "").strip().rstrip("/")
    or "https://muyu-music-mcp.go.altare.global"
)
PCM_SAMPLE_RATE = 24000  # 设备 I2S 输出采样率，直接匹配，设备端无需重采样
# ffmpeg 在免费容器里第一次冷启动可能较慢，给足超时。
TRANSCODE_TIMEOUT = 90

# ---- 缓存 + 预取 ----
# 缓存原始 MP3（而非转码后的 PCM）：MP3 约 3MB/首，PCM 约 9MB/首，容器磁盘紧张。
# 真正慢的是海外节点下载国内 CDN 的 MP3，转码本身 600x+ 实时可忽略。
CACHE_DIR = os.path.join(tempfile.gettempdir(), "muyu_music_cache")
try:
    os.makedirs(CACHE_DIR, exist_ok=True)
except OSError as _exc:
    log.warning("无法创建缓存目录 %s: %s", CACHE_DIR, _exc)
CACHE_MAX_BYTES = int(os.environ.get("CACHE_MAX_MB", "24")) * 1024 * 1024
# 预取/转码共用的小线程池（阻塞式 HTTP + ffmpeg 丢这里，绝不卡 event loop）
_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="muyu")
# key -> .mp3 路径；预取任务在 resolve 阶段写入，/pcm 命中后直接读本地文件。
# 用 threading.Lock 保护，因为 /pcm 的 to_thread 与预取线程会并发访问。
_CACHE_LOCK = threading.Lock()

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "muyu-music-mcp", "version": "1.0.0"}
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

# --------------------------------------------------------------------------
# 工具定义：工具名 / 描述 / 参数 schema
# 注意：description 直接喂给 LLM，写清楚"何时调用"和"返回后要做什么"。
# --------------------------------------------------------------------------
TOOLS = [
    {
        "name": "resolve_music_url",
        "description": (
            "搜索歌曲并解析出可直接播放的音频URL。当用户说'播放/放/听某首歌'时"
            "必须先调用本工具。返回 url/song/artist 以及 device_arguments。"
            "解析成功后，必须立即调用设备端工具 self.online_music.play_music，"
            "并把 device_arguments 原样作为它的参数传入，不要修改url，不要只说话不播放。"
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "歌曲名，可带歌手，例如：青花瓷 或 周杰伦 青花瓷",
                },
                "artist": {
                    "type": "string",
                    "description": "歌手名，可选，用于提高搜索准确度，例如：周杰伦",
                },
            },
            "required": ["query"],
        },
    },
    {
        "name": "stop_music",
        "description": (
            "停止当前正在播放的音乐。当用户说'停止播放/别放了/关掉音乐'时调用。"
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
]


# --------------------------------------------------------------------------
# 网易云搜歌 → HTTP 明文直链
# --------------------------------------------------------------------------
def _http_get_json(url: str, timeout: int = 12, retries: int = 2) -> Optional[Dict[str, Any]]:
    # 云端容器（如新加坡节点）访问 music.163.com 偶发超时/被限，
    # 加指数退避重试，避免因单次网络抖动误判为"解析失败"。
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    last_exc = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8", "replace"))
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            log.warning("HTTP 请求失败(第%d/%d次) %s: %s",
                        attempt + 1, retries + 1, url.split("?")[0], exc)
            if attempt < retries:
                time.sleep(0.6 * (attempt + 1))
    return None


def _clean_query(query: str, artist: str = "") -> str:
    """去掉语音识别常见的句尾语气词，避免搜成钢琴版等错误结果。"""
    q = (query or "").strip()
    for word in ("给我听", "给我放", "听一下", "放一下", "来一首", "放一首", "播放"):
        q = q.replace(word, " ")
    for ch in ("听", "吧", "呗", "呀", "哦", "哈", "啊", "的歌", "歌曲"):
        if q.endswith(ch) and len(q) > len(ch):
            q = q[: -len(ch)]
    # 去掉 ASR 自动加的句末标点（。？！,.?! 等），避免搜成"青花瓷。"
    q = re.sub(r"[。？！?！.,，、；;：:]+$", "", q).strip()
    q = q.strip()
    if artist:
        artist = artist.strip()
        if artist and artist not in q:
            q = f"{artist} {q}"
    return q


def resolve_music(query: str, artist: str = "") -> Dict[str, Any]:
    """搜索并解析第一首可播放歌曲。返回 dict，playable=False 表示失败。"""
    q = _clean_query(query, artist)
    if not q:
        return {"playable": False, "reason": "空的歌名"}

    log.info("搜歌: %s", q)
    params = urllib.parse.urlencode(
        {"s": q, "type": 1, "offset": 0, "limit": 5}
    )
    search_url = f"http://music.163.com/api/search/get?{params}"
    data = _http_get_json(search_url)
    if not data or data.get("code") != 200:
        return {"playable": False, "reason": "搜索接口无响应"}

    try:
        songs = data["result"]["songs"]
    except (KeyError, TypeError):
        return {"playable": False, "reason": "搜索无结果"}

    if not songs:
        return {"playable": False, "reason": "没有匹配的歌曲"}

    # 候选排序：网易云的 artists 字段经常是脏数据（翻唱版也可能挂原唱名字），
    # 因此以"歌名干净度"为主排序：完全等于歌名 > 无括号后缀 > 无翻唱标签。
    bad_tags = ("钢琴版", "治愈版", "翻唱", "cover", "伴奏", "纯音乐",
                "现场版", "live", "remix", "dj版", "铃声", "片段", "正式版")
    clean_name = _clean_query(query)  # 去掉语气词后的纯歌名

    def score(song: Dict[str, Any]) -> int:
        s = 0
        nm = (song.get("name") or "").strip()
        low = nm.lower()
        # 歌名精确等于用户所说的歌名 —— 最优先
        if nm == clean_name:
            s += 100
        # 带任何翻唱/版本后缀都扣分
        for tag in bad_tags:
            if tag in low:
                s -= 30
        # 带括号（版本标注）扣分
        if "(" in nm or "（" in nm:
            s -= 15
        # 歌名越短越接近原版
        s -= len(nm) * 0.5
        return int(s)

    ranked = sorted(songs[:8], key=score, reverse=True)

    tried = 0
    for song in ranked[:5]:
        sid = song.get("id")
        name = song.get("name") or q
        artists = song.get("artists") or []
        artist_name = "/".join(a.get("name", "") for a in artists if a)
        tried += 1

        # 取播放直链。ids 必须是 [id] 形式的 JSON 数组字符串。
        ids_json = json.dumps([sid], separators=(",", ":"))
        url_params = urllib.parse.urlencode(
            {"id": sid, "ids": ids_json, "br": MUSIC_BR}
        )
        url_api = f"http://music.163.com/api/song/enhance/player/url?{url_params}"
        d = _http_get_json(url_api)
        if not d or d.get("code") != 200:
            continue
        try:
            item = d["data"][0]
        except (KeyError, IndexError, TypeError):
            continue
        direct = item.get("url")
        if not direct:
            # 无版权 / VIP 歌曲，试下一首
            log.info("《%s》无播放直链，换下一首", name)
            continue

        # 强制转成 http（网易云返回的本来就是 http 明文，保险起见）
        if direct.startswith("https://"):
            direct = "http://" + direct[len("https://") :]

        log.info("解析成功: %s - %s", artist_name, name)
        return {
            "playable": True,
            "url": direct,
            "song": name,
            "artist": artist_name,
            "tried": tried,
        }

    return {"playable": False, "reason": f"前 {tried} 首均无播放直链(可能版权限制)"}


# --------------------------------------------------------------------------
# 缓存 + 预取层：把慢的"海外节点下载国内 MP3"提前/复用，冷启动降到转码级。
# --------------------------------------------------------------------------
def _cache_path(song: str, artist: str) -> str:
    """歌名+歌手 -> 稳定的缓存文件名（同一首歌跨进程命中）。"""
    key = hashlib.md5(f"{artist}|{song}".encode("utf-8")).hexdigest()
    return os.path.join(CACHE_DIR, key + ".mp3")


def _download_mp3(direct_url: str, dest: str, timeout: int = 60) -> bool:
    """把 MP3 直链下载到缓存文件。先写 .part 再原子改名，避免半文件被读到。"""
    part = dest + ".part"
    try:
        req = urllib.request.Request(direct_url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=timeout) as resp, open(part, "wb") as f:
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                f.write(chunk)
        os.replace(part, dest)
        size = os.path.getsize(dest)
        log.info("缓存下载完成: %s (%d 字节)", os.path.basename(dest), size)
        _trim_cache()
        return size > 0
    except Exception as exc:  # noqa: BLE001
        log.warning("缓存下载失败: %s", exc)
        try:
            if os.path.exists(part):
                os.remove(part)
        except OSError:
            pass
        return False


def _trim_cache() -> None:
    """缓存超过上限时按最旧修改时间淘汰，防止塞满容器磁盘。"""
    try:
        files = []
        total = 0
        for fn in os.listdir(CACHE_DIR):
            if not fn.endswith(".mp3"):
                continue
            p = os.path.join(CACHE_DIR, fn)
            st = os.stat(p)
            files.append((st.st_mtime, p, st.st_size))
            total += st.st_size
        if total <= CACHE_MAX_BYTES:
            return
        files.sort()  # 最旧优先淘汰
        for _, p, sz in files:
            if total <= CACHE_MAX_BYTES:
                break
            try:
                os.remove(p)
                total -= sz
                log.info("缓存淘汰(超限): %s", os.path.basename(p))
            except OSError:
                pass
    except Exception as exc:  # noqa: BLE001
        log.warning("缓存清理异常: %s", exc)


def ensure_cached(song: str, artist: str) -> Optional[str]:
    """返回本地 MP3 缓存路径；未命中则同步搜歌+下载。供 /pcm 与预取共用。

    命中缓存时零网络开销——这是二次点歌秒开的关键。
    """
    path = _cache_path(song, artist)
    if os.path.exists(path) and os.path.getsize(path) > 0:
        log.info("缓存命中: %s - %s -> %s", artist, song, os.path.basename(path))
        return path

    log.info("缓存未命中，下载中: %s - %s", artist, song)
    info = resolve_music(song, artist)
    direct = info.get("url") if info.get("playable") else None
    if not direct:
        log.error("搜歌失败，无法缓存: %s - %s", artist, song)
        return None
    return path if _download_mp3(direct, path) else None


def prefetch_async(song: str, artist: str) -> None:
    """③ 后台预取：resolve_music_url 阶段调用，趁 LLM 回复+下发 play_music
    的 2~5 秒窗口提前把 MP3 下到缓存。若已缓存则直接跳过。"""
    path = _cache_path(song, artist)
    if os.path.exists(path) and os.path.getsize(path) > 0:
        log.info("预取跳过(已缓存): %s - %s", artist, song)
        return

    def _job() -> None:
        with _CACHE_LOCK:
            # 双重检查：等待锁期间可能已被 /pcm 或另一次预取下载好。
            if os.path.exists(path) and os.path.getsize(path) > 0:
                return
            info = resolve_music(song, artist)
            direct = info.get("url") if info.get("playable") else None
            if not direct:
                log.warning("预取搜歌失败: %s - %s", artist, song)
                return
            log.info("预取开始: %s - %s", artist, song)
            _download_mp3(direct, path)

    _POOL.submit(_job)
    log.info("预取已调度: %s - %s", artist, song)


# --------------------------------------------------------------------------
# 云端转码：MP3 -> 裸 PCM（24 kHz / mono / s16le）
# 设备端 C3 只有 320 KB RAM，装不下 libmad 的 ~30 KB 连续解码缓冲（还要和
# mbedTLS/TTS 抢内存），因此解码工作全部移到这台云容器上做。设备只管流式
# 下载已经解码好的 PCM 字节，直接喂 I2S。
# --------------------------------------------------------------------------
def find_ffmpeg() -> Optional[str]:
    """找到 ffmpeg 可执行文件（系统安装或 imageio-ffmpeg 附带）。"""
    p = shutil.which("ffmpeg")
    if p:
        return p
    try:
        import imageio_ffmpeg  # type: ignore
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:  # noqa: BLE001
        return None


def resolve_direct_url(query: str, artist: str = "") -> Optional[str]:
    """只取第一首可播放的 MP3 直链（供 /pcm 端点转码用）。"""
    info = resolve_music(query, artist)
    return info.get("url") if info.get("playable") else None


def transcode_pcm(query: str, artist: str, write) -> int:
    """取本地缓存 MP3（未命中则下载）-> ffmpeg 转码 -> 流式写入 write(bytes)。

    返回写入的字节数；失败时写日志并返回 0。全部同步执行，由调用方丢线程池。
    关键：ffmpeg 的输入是本地文件，不再是从海外节点拉国内 CDN——转码全程
    走本地磁盘，秒级启动、稳定 48KB/s+，不会因下载慢而让设备超时断连。
    """
    ffmpeg = find_ffmpeg()
    if not ffmpeg:
        log.error("找不到 ffmpeg；请在容器里安装：apt install -y ffmpeg")
        return 0

    # ① 缓存：命中直接读本地文件；未命中同步下载一次（后续同一首歌秒开）。
    mp3_path = ensure_cached(query, artist)
    if not mp3_path:
        log.error("缓存/下载失败，无法转码: %s %s", query, artist)
        return 0
    log.info("转码开始: %s %s -> %d Hz mono s16le (本地缓存)",
             artist, query, PCM_SAMPLE_RATE)

    cmd = [
        ffmpeg,
        "-nostdin", "-hide_banner", "-loglevel", "error",
        "-i", mp3_path,              # 本地文件，非远程直链
        "-vn",                       # 不要视频
        "-ac", "1",                  # 单声道
        "-ar", str(PCM_SAMPLE_RATE), # 24 kHz
        "-f", "s16le",               # 裸 signed-16-bit little-endian
        "pipe:1",
    ]
    total = 0
    try:
        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        assert proc.stdout is not None
        while True:
            chunk = proc.stdout.read(8192)
            if not chunk:
                break
            write(chunk)
            total += len(chunk)
        proc.stdout.close()
        # 等待结束，避免僵尸进程；stderr 读出来仅用于诊断
        err = proc.stderr.read(2048) if proc.stderr else b""
        proc.wait(timeout=10)
        if proc.returncode != 0:
            log.warning("ffmpeg 退出码 %d: %s", proc.returncode,
                        err.decode("utf-8", "replace")[:300])
    except Exception as exc:  # noqa: BLE001
        log.error("转码异常: %s", exc)
    log.info("转码完成: %s，共 %d 字节（约 %.1f 秒音频）",
             query, total, total / (PCM_SAMPLE_RATE * 2) if total else 0)
    return total


# --------------------------------------------------------------------------
# Opus 低码率流：把 MP3 转成 Ogg/Opus，再拆成「2 字节长度前缀 + Opus 包」的
# 帧流发给设备。设备端复用 TTS 已有的 esp_opus_dec 解码器，码率从 PCM 的
# 48 KB/s 降到 ~4 KB/s，彻底消除海外节点到设备的跨境带宽瓶颈。
# --------------------------------------------------------------------------
OPUS_BITRATE = os.environ.get("OPUS_BITRATE", "24k")  # 24 kbps ≈ 3 KB/s
# 按帧时长实时推送：设备 I2S 每帧播放 frame_ms 音频，服务端必须同速下发，
# 否则整首歌几秒内灌满设备小队列 -> 丢帧 -> 卡顿。设为 0 可关闭 pacing。
OPUS_PACE = os.environ.get("OPUS_PACE", "1") not in ("0", "false", "False", "no")
OPUS_FRAME_MS = 60  # 设备端解码器偏好 60ms；ffmpeg 实际帧长由 TOC 告知设备
# 批量发送：累积约 OPUS_BATCH_MS 的帧合并成一个 chunk 再发。逐帧(20ms)发会让
# 设备的 esp_http_client 频繁 EAGAIN 空转，7 秒音频被拉长到 65 秒。批量后每
# 次 read 能拿到约 10 帧、形成缓冲，节奏仍为实时。0=关闭批量(逐帧发)。
OPUS_BATCH_MS = int(os.environ.get("OPUS_BATCH_MS", "200"))


def _opus_frame_ms(pkt: bytes) -> int:
    """从 Opus 包首字节 TOC 解析单帧时长(ms)，供设备端配置解码器。

    Opus TOC: config = (toc >> 3) & 0x1f
      config 0..11  : SILK  10/20/40/60 ms
      config 12..15 : Hybrid 10/20 ms
      config 16..31 : CELT  2.5/5/10/20 ms
    设备端解码器只支持 5/10/20/40/60/80/100/120 ms，这里映射到最接近值。
    """
    if not pkt:
        return 20
    config = (pkt[0] >> 3) & 0x1f
    if config < 12:
        ms = (10, 20, 40, 60)[config % 4]
    elif config < 16:
        ms = (10, 20)[(config - 12) % 2]
    else:
        ms = (2.5, 5, 10, 20)[(config - 16) % 4]
    # 映射到设备端支持的帧长
    if ms <= 5:
        return 5
    if ms <= 10:
        return 10
    if ms <= 20:
        return 20
    if ms <= 40:
        return 40
    return 60


def _opus_packet_ms(pkt: bytes) -> float:
    """一个 Opus 包承载的总音频时长(ms)，用于服务端实时 pacing。

    TOC 低 2 位 code: 0=1帧, 1/2=2帧, 3=N帧(N 在下一字节低6位)。
    每个包可能打包多帧，pacing 必须按总时长而非单帧时长 sleep。
    """
    if not pkt:
        return 20.0
    frame = float(_opus_frame_ms(pkt))
    code = pkt[0] & 0x03
    if code == 3:
        nframes = (pkt[1] & 0x3f) if len(pkt) > 1 else 1
        return frame * max(1, nframes)
    if code in (1, 2):
        return frame * 2
    return frame


def _iter_ogg_opus_packets(chunks):
    """增量解析 Ogg 页，按 lacing values 还原完整 Opus 包。

    chunks: 可迭代的 bytes 块（ffmpeg stdout）。逐页解析，跨页的 Opus 包用
    pending 累积，遇到 lacing<255 才 yield 一个完整包。整首歌不载入内存。
    """
    buf = bytearray()
    pending = bytearray()
    page_count = 0
    for chunk in chunks:
        buf.extend(chunk)
        while True:
            if len(buf) < 27:
                break
            if buf[0:4] != b"OggS":
                idx = buf.find(b"OggS")
                if idx < 0:
                    buf.clear()
                    break
                del buf[:idx]
                continue
            nseg = buf[26]
            if len(buf) < 27 + nseg:
                break
            seg_table = buf[27:27 + nseg]
            body_len = sum(seg_table)
            if len(buf) < 27 + nseg + body_len:
                break
            body = buf[27 + nseg:27 + nseg + body_len]
            del buf[:27 + nseg + body_len]
            page_count += 1
            off = 0
            for lace in seg_table:
                pending.extend(body[off:off + lace])
                off += lace
                if lace < 255:  # 包结束
                    yield bytes(pending)
                    pending.clear()
    if page_count == 0:
        log.warning("Ogg 解析未读到任何页")


def transcode_opus(query: str, artist: str, write) -> int:
    """取本地缓存 MP3 -> ffmpeg 转 Ogg/Opus -> 拆包 -> 流式写帧流。

    帧格式: [2 字节大端长度][1 字节帧时长 ms][Opus 包内容]
    设备端按此切包，用帧时长配置 esp_opus_dec 解码器，输出 24kHz PCM 写 I2S。
    返回写入字节数。
    """
    ffmpeg = find_ffmpeg()
    if not ffmpeg:
        log.error("找不到 ffmpeg；请在容器里安装：apt install -y ffmpeg")
        return 0
    mp3_path = ensure_cached(query, artist)
    if not mp3_path:
        log.error("缓存/下载失败，无法转码: %s - %s", artist, query)
        return 0
    log.info("Opus 转码开始: %s - %s -> ogg/opus %s", artist, query, OPUS_BITRATE)

    cmd = [
        ffmpeg,
        "-nostdin", "-hide_banner", "-loglevel", "error",
        "-i", mp3_path,
        "-vn",
        "-ac", "1",
        "-c:a", "libopus",
        "-b:a", OPUS_BITRATE,
        "-f", "ogg",
        "pipe:1",
    ]
    total = 0
    npackets = 0
    first_ms = 0
    batch = []          # accumulating frames for one chunked write
    batch_ms = 0.0      # audio duration (ms) currently in batch
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        assert proc.stdout is not None

        def chunks():
            while True:
                c = proc.stdout.read(8192)
                if not c:
                    break
                yield c

        for pkt in _iter_ogg_opus_packets(chunks()):
            if not pkt:
                continue
            if pkt[:8] in (b"OpusHead", b"OpusTags"):
                continue
            if len(pkt) > 0xFFFF:
                continue
            if not first_ms:
                first_ms = _opus_frame_ms(pkt)
                log.info("Opus 首帧时长=%dms, 首包=%d字节", first_ms, len(pkt))
            frame_ms = _opus_frame_ms(pkt)
            frame = struct.pack(">HB", len(pkt), frame_ms) + pkt
            batch.append(frame)
            batch_ms += _opus_packet_ms(pkt)
            total += len(frame)
            npackets += 1
            # Flush the batch once it holds ~OPUS_BATCH_MS of audio. Sending one
            # chunk per 20 ms frame starves the device's HTTP reader (EAGAIN),
            # stretching playback. Batching gives it several frames per read.
            # Sleep exactly the batch's audio duration so the pace stays real time.
            if not OPUS_PACE or batch_ms >= OPUS_BATCH_MS:
                if batch:
                    write(b"".join(batch))
                    batch.clear()
                if OPUS_PACE and batch_ms > 0:
                    time.sleep(batch_ms / 1000.0)
                batch_ms = 0.0
        # Flush any remaining frames at EOF.
        if batch:
            write(b"".join(batch))
            batch.clear()
        proc.stdout.close()
        err = proc.stderr.read(2048) if proc.stderr else b""
        proc.wait(timeout=10)
        if proc.returncode != 0:
            log.warning("ffmpeg(opus) 退出码 %d: %s", proc.returncode,
                        err.decode("utf-8", "replace")[:300])
    except Exception as exc:  # noqa: BLE001
        log.error("Opus 转码异常: %s", exc)
    log.info("Opus 转码完成: %s，%d 包 / %d 字节", query, npackets, total)
    return total


def pcm_stream_url(query: str, artist: str = "", opus: bool = True) -> str:
    """生成设备端可下载的流 URL。

    opus=True(默认): /opus 低码率 Opus 帧流（~4KB/s，根治跨境带宽瓶颈）。
    opus=False      : /pcm 裸 24k s16le（48KB/s，旧设备兼容回退）。
    """
    params = urllib.parse.urlencode({"q": query, "artist": artist})
    base = PUBLIC_BASE_URL or "http://127.0.0.1:10000"
    path = "/opus" if opus else "/pcm"
    return f"{base}{path}?{params}"


# --------------------------------------------------------------------------
# JSON-RPC 2.0 处理
# --------------------------------------------------------------------------
def _result(msg_id: Any, result: Dict[str, Any]) -> str:
    return json.dumps(
        {"jsonrpc": "2.0", "id": msg_id, "result": result},
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _tool_text(msg_id: Any, text: str, is_error: bool = False) -> str:
    """工具结果：result.content[0].text 是 LLM 实际读到的内容。"""
    result = {
        "content": [{"type": "text", "text": text}],
        "isError": is_error,
    }
    return _result(msg_id, result)


async def handle_message(raw: str) -> Optional[str]:
    """处理一条入站 JSON-RPC 消息，返回要发回的字符串（无需回复则返回 None）。"""
    try:
        msg = json.loads(raw)
    except json.JSONDecodeError:
        log.warning("收到非 JSON 消息: %r", raw[:100])
        return None

    if not isinstance(msg, dict):
        return None

    method = msg.get("method")
    msg_id = msg.get("id", 0)

    # 通知类消息（无 id）不需要回复
    if method in ("notifications/initialized", "initialized", "notifications/cancelled"):
        return None

    if method == "initialize":
        log.info("initialize 握手")
        return _result(
            msg_id,
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": SERVER_INFO,
            },
        )

    if method == "ping":
        return _result(msg_id, {})

    if method == "tools/list":
        log.info("tools/list: %d 个工具", len(TOOLS))
        return _result(msg_id, {"tools": TOOLS})

    if method == "tools/call":
        params = msg.get("params") or {}
        name = params.get("name", "")
        args = params.get("arguments") or {}
        log.info("tools/call: %s", name)

        if name == "resolve_music_url":
            query = args.get("query") or args.get("song") or ""
            artist = args.get("artist") or ""
            # 阻塞式 HTTP 丢线程池，避免卡死 event loop 导致 ping 发不出去/连接被掐断
            info = await asyncio.to_thread(resolve_music, str(query), str(artist))
            if not info.get("playable"):
                return _tool_text(
                    msg_id,
                    f"解析失败：{info.get('reason', '未知原因')}。请换个歌名或歌手再试。",
                    is_error=True,
                )
            # ③ 后台预取：趁 LLM 生成回复 + 下发 play_music 的空档，提前下载 MP3。
            # 等设备真正来请求 /pcm 时缓存已就绪，冷启动被隐藏在对话时延里。
            prefetch_async(str(info["song"]), str(info["artist"]))

            # 关键：url 指向云端 /pcm 转码端点（设备端只流式下载现成 PCM），
            # 不再是网易云 MP3 直链（C3 没有足够内存解码 MP3）。
            pcm_url = pcm_stream_url(info["song"], info["artist"])
            # device_arguments 必须与设备端 inputSchema 完全一致：
            # self.online_music.play_music 必填 url + song，可选 artist
            device_arguments = {
                "url": pcm_url,
                "song": info["song"],
                "artist": info["artist"],
            }
            # 返回值控制在 1024 字节内（小智设备端限制）
            text = json.dumps(
                {
                    "ok": True,
                    "song": info["song"],
                    "artist": info["artist"],
                    "device_arguments": device_arguments,
                    "hint": "立即调用设备端 self.online_music.play_music，参数原样使用 device_arguments",
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
            return _tool_text(msg_id, text)

        if name in ("stop_music", "self.online_music.stop"):
            # 停止播放由设备端工具完成；这里告诉 LLM 去调设备端工具。
            return _tool_text(
                msg_id,
                "请调用设备端工具 self.online_music.stop 停止音乐。",
            )

        return _tool_text(msg_id, f"未知工具: {name}", is_error=True)

    # 未知方法
    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        },
        ensure_ascii=False,
    )


# --------------------------------------------------------------------------
# 健康检查 HTTP 服务（供 Render/Railway 判定存活，防止免费层休眠）
# 只监听 0.0.0.0:PORT，返回 200。用标准库实现，零额外依赖。
# --------------------------------------------------------------------------
async def _health_handler(reader: asyncio.StreamReader,
                          writer: asyncio.StreamWriter) -> None:
    try:
        # 读请求头（最多 8 KB，/pcm?q=中文 编码后可能较长）
        head = await reader.readuntil(b"\r\n\r\n")
        request_line = head.split(b"\r\n", 1)[0].decode("utf-8", "replace")
        parts = request_line.split(" ")
        path = parts[1] if len(parts) >= 2 else "/"

        if path.startswith("/pcm") or path.startswith("/opus"):
            is_opus = path.startswith("/opus")
            endpoint = "/opus" if is_opus else "/pcm"
            # /opus|/pcm?q=<歌名>&artist=<歌手> -> 流式音频帧
            query = urllib.parse.parse_qs(urllib.parse.urlparse(path).query)
            song = (query.get("q") or [""])[0]
            artist = (query.get("artist") or [""])[0]
            if not song:
                writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                await writer.drain()
                return
            log.info("%s 请求: %s - %s", endpoint, artist, song)
            # 先发 200 + chunked 头，让设备端立刻开始读取（边转边传）。
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/octet-stream\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n\r\n"
            )
            await writer.drain()

            loop = asyncio.get_running_loop()

            def send_chunk(data: bytes) -> None:
                # ffmpeg 子进程在线程池里，写回 socket 必须切回 event loop。
                future = asyncio.run_coroutine_threadsafe(_write_chunk(writer, data), loop)
                future.result(timeout=30)

            transcoder = transcode_opus if is_opus else transcode_pcm
            total = await asyncio.to_thread(transcoder, song, artist, send_chunk)
            # chunked 终止块
            writer.write(b"0\r\n\r\n")
            await writer.drain()
            log.info("%s 完成: %s，%d 字节", endpoint, song, total)
            return

        # 默认健康检查
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 2\r\n"
            b"Connection: close\r\n\r\nOK"
        )
        await writer.drain()
    except asyncio.IncompleteReadError:
        pass
    except Exception as exc:  # noqa: BLE001
        log.warning("HTTP handler 异常: %s", exc)
    finally:
        try:
            writer.close()
        except Exception:  # noqa: BLE001
            pass


async def _write_chunk(writer: asyncio.StreamWriter, data: bytes) -> None:
    """把一个 ffmpeg 输出块以 chunked 编码写回设备。"""
    if not data:
        return
    writer.write(("%X\r\n" % len(data)).encode("ascii") + data + b"\r\n")
    await writer.drain()


async def run_health_server() -> None:
    port = int(os.environ.get("PORT", "10000"))
    try:
        server = await asyncio.start_server(
            _health_handler, host="0.0.0.0", port=port
        )
        log.info("健康检查服务监听 0.0.0.0:%d", port)
        async with server:
            await server.serve_forever()
    except Exception as exc:  # noqa: BLE001
        log.warning("健康检查服务启动失败（本地运行可忽略）: %s", exc)


# --------------------------------------------------------------------------
# WebSocket 主循环（带断线重连）
# --------------------------------------------------------------------------
async def ws_loop() -> None:
    if not MCP_ENDPOINT:
        log.error(
            "未设置 MCP_ENDPOINT。请在小智控制台获取 wss://api.xiaozhi.me/mcp/?token=... "
            "并通过环境变量或 .env 提供。"
        )
        raise SystemExit(1)

    log.info("连接小智 MCP 接入点: %s", _mask_endpoint(MCP_ENDPOINT))

    backoff = 1.0
    while True:
        try:
            async with websockets.connect(
                MCP_ENDPOINT,
                # 主动心跳：空闲 WebSocket 会被中间代理/NAT 掐断
                # （日志里 "no close frame received or sent" 每 1-2 分钟一次）。
                # 每 20s 发一次 ping 保活；入站 ping 仍由 handle_message 回复。
                ping_interval=20,
                ping_timeout=20,
                max_size=None,
                open_timeout=20,
            ) as ws:
                log.info("已连接，等待云端消息（initialize / tools/list / tools/call）")
                backoff = 1.0
                async for raw in ws:
                    reply = await handle_message(raw)
                    if reply is not None:
                        await ws.send(reply)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.warning("连接断开: %s；%.1f 秒后重连", exc, backoff)
            await asyncio.sleep(backoff + random.random() * 0.3)
            backoff = min(backoff * 2, 60.0)


async def run() -> None:
    # 两个任务并发：健康检查端口 + WebSocket MCP 长连接
    await asyncio.gather(
        run_health_server(),
        ws_loop(),
    )


def _mask_endpoint(url: str) -> str:
    """日志里隐藏 token。"""
    return re.sub(r"(token=)[^&\s]+", r"\1***", url)


# 直接启动（Altare 用 python music_mcp_server.py 运行）
try:
    asyncio.run(run())
except KeyboardInterrupt:
    log.info("已退出")
