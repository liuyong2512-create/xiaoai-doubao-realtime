"""
免 VIP 全网免费点歌与本地曲库模块（借鉴 xiaomusic 的 yt-dlp 思路）
- 内置局域网 HTTP 音乐文件服务（端口 4398，指向 D:\\open-xiaoai\\music）
- 优先匹配本地曲库缓存（0.01s 秒播），未命中则自动调用 yt-dlp.exe 拉取完整音频（m4a/mp3）
- 推送给 LX06 音箱原生播放器（miplayer -f URL）满血音质播放
"""
import asyncio
import functools
import http.server
import os
import re
import socket
import socketserver
import subprocess
import threading
import urllib.parse

MUSIC_DIR = r"D:\open-xiaoai\music"
YTDLP_EXE = r"D:\open-xiaoai\yt-dlp.exe"
MUSIC_HTTP_PORT = 4398
AUDIO_EXTS = (".m4a", ".mp3", ".aac", ".wav", ".flac", ".ogg")

_http_started = False


def get_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("192.168.0.1", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "192.168.0.150"


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        pass


class _ThreadingTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


def start_music_http_server():
    global _http_started
    if _http_started:
        return
    os.makedirs(MUSIC_DIR, exist_ok=True)
    handler = functools.partial(_QuietHandler, directory=MUSIC_DIR)
    server = _ThreadingTCPServer(("0.0.0.0", MUSIC_HTTP_PORT), handler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    _http_started = True
    print(f"🎵 本地免费曲库 HTTP 服务已启动: http://{get_lan_ip()}:{MUSIC_HTTP_PORT} (目录: {MUSIC_DIR})", flush=True)


def extract_song_query(text: str) -> str:
    """从自然语言指令中提取干净的歌名/歌手关键词"""
    s = text.strip()
    s = re.sub(r"[。！？!?，,、]+$", "", s)
    # 去掉常见前缀口语
    prefixes = [
        r"^(请|帮我|给我|我要|我想|麻烦|能不能|可以)?\s*",
        r"(免费)?(播放|放一首|放首|放一曲|放歌|来一首|来首|听一首|听首|听听|点一首|点歌)\s*",
        r"^(一首|首)?\s*",
    ]
    for p in prefixes:
        s = re.sub(p, "", s).strip()
    # 去掉末尾“的歌 / 的音乐 / 歌曲 / 的 / 吧”
    s = re.sub(r"(的歌曲|的歌|的音乐|歌曲|音乐|的|吧|呀|哦|喔)+$", "", s).strip()
    return s


def find_local_song(query: str) -> str | None:
    """在 D:\\open-xiaoai\\music 目录中模糊匹配本地音频文件"""
    if not os.path.isdir(MUSIC_DIR) or not query:
        return None
    tokens = [t.lower() for t in re.split(r"[\s的\-_]+", query) if t.strip()]
    if not tokens:
        return None
    best_file = None
    best_score = 0
    for fn in os.listdir(MUSIC_DIR):
        if not fn.lower().endswith(AUDIO_EXTS):
            continue
        low = fn.lower()
        score = sum(1 for t in tokens if t in low)
        if score == len(tokens) and score > best_score:
            best_score = score
            best_file = fn
    return best_file


def _download_sync(query: str) -> str | None:
    """同步调用 yt-dlp.exe 搜索并下载单曲音频到 MUSIC_DIR"""
    if not os.path.exists(YTDLP_EXE):
        print(f"⚠️ 未找到 yt-dlp.exe: {YTDLP_EXE}", flush=True)
        return None
    os.makedirs(MUSIC_DIR, exist_ok=True)
    before = set(os.listdir(MUSIC_DIR))
    # 清理文件名中的非法字符
    safe_base = re.sub(r'[\\/:*?"<>|]+', "_", query).strip()[:60] or "song"
    out_tpl = os.path.join(MUSIC_DIR, f"{safe_base}.%(ext)s")

    # 只说歌手名（如“周杰伦”）时自动加“官方MV”避开2小时串烧合集；搜前2条命中第一首单曲即停
    search_term = f"{query} 官方MV" if len(query) <= 4 else query
    cmd = [
        YTDLP_EXE,
        "--js-runtimes", "node",
        "--no-playlist",
        "--max-downloads", "1",
        "--max-filesize", "30M",
        "--match-filter", "duration < 600 & duration > 60",
        "-f", "bestaudio[ext=m4a]/bestaudio[ext=mp3]/bestaudio",
        "-o", out_tpl,
        f"ytsearch2:{search_term}",
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=45, encoding="utf-8", errors="ignore")
        # yt-dlp 达到 --max-downloads 1 时会返回 101，属于正常成功退出
        if proc.returncode not in (0, 101):
            print(f"⚠️ yt-dlp 下载返回码 {proc.returncode}: {proc.stderr[-200:]}", flush=True)
    except Exception as e:
        print(f"⚠️ yt-dlp 执行异常: {e}", flush=True)
        return None

    # 找到刚下载的文件
    for ext in AUDIO_EXTS:
        cand = f"{safe_base}{ext}"
        if os.path.exists(os.path.join(MUSIC_DIR, cand)):
            return cand
    after = set(os.listdir(MUSIC_DIR)) - before
    for fn in after:
        if fn.lower().endswith(AUDIO_EXTS):
            return fn
    return None


async def resolve_song_url(text: str) -> tuple[str | None, str, bool]:
    """
    返回 (url, 歌曲名, 是否命中本地缓存)
    """
    query = extract_song_query(text)
    if not query:
        return None, "", False

    local = find_local_song(query)
    if local:
        url = f"http://{get_lan_ip()}:{MUSIC_HTTP_PORT}/{urllib.parse.quote(local)}"
        return url, query, True

    loop = asyncio.get_running_loop()
    downloaded = await loop.run_in_executor(None, _download_sync, query)
    if downloaded:
        url = f"http://{get_lan_ip()}:{MUSIC_HTTP_PORT}/{urllib.parse.quote(downloaded)}"
        return url, query, False
    return None, query, False
