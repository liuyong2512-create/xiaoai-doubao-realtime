"""
小爱音箱 Pro (LX06) x 火山引擎「豆包端到端实时语音大模型」服务端
- 零硬编码密钥：全部从同目录 config.json 读取（参考 config.example.json）
- 硬件级极速唤醒：借用音箱 4 麦克风阵列「小爱同学」唤醒 + 0ms 本地缓存应答音，体感 0.1s 响应
- 实时通话与联网：直连豆包端到端实时语音大模型 1.2.1.1 + 豆包搜索 web_custom_api 实时联网
- 精准防回声与秒打断：按 24kHz 实际播音时长防回声自言自语；播报中途喊「小爱同学 / 停一下」0.1s 闭嘴
- 底层能力保留：放歌（酷狗音乐）、调音量、定闹钟、米家家电控制自动 0 等待转交音箱原厂执行
"""
import asyncio
import datetime
import gzip
import json
import os
import re
import struct
import time
import uuid

import numpy as np
import sherpa_onnx
import websockets

import music_player

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
CHAT_LOG_DIR = os.path.join(BASE_DIR, "chat_logs")


def log_chat(role: str, text: str):
    """按日期将对话与点歌记录追加写入 chat_logs/YYYY-MM-DD.jsonl 并实时刷新网页"""
    try:
        os.makedirs(CHAT_LOG_DIR, exist_ok=True)
        now = datetime.datetime.now()
        path = os.path.join(CHAT_LOG_DIR, f"{now.strftime('%Y-%m-%d')}.jsonl")
        rec = {
            "time": now.strftime("%H:%M:%S"),
            "date": now.strftime("%Y-%m-%d"),
            "role": role,
            "text": text,
        }
        with open(path, "a", encoding="utf-8") as fp:
            fp.write(json.dumps(rec, ensure_ascii=False) + "\n")
        try:
            import open_chat_logs
            open_chat_logs.build_html()
        except Exception:
            pass
    except Exception:
        pass

if not os.path.exists(CONFIG_PATH):
    raise FileNotFoundError(
        f"未找到配置文件 {CONFIG_PATH}，请先复制 config.example.json 为 config.json 并填入火山引擎密钥。"
    )

with open(CONFIG_PATH, "r", encoding="utf-8") as _fp:
    CFG = json.load(_fp)

VOLC = CFG["volcengine"]
AST = CFG["assistant"]
SRV = CFG["server"]

APP_ID = VOLC["app_id"]
ACCESS_TOKEN = VOLC["access_token"]
RESOURCE_ID = VOLC.get("resource_id", "volc.speech.dialog")
APP_KEY = VOLC.get("app_key", "PlgvMymc7f3tQnJ6")
WS_URL = VOLC.get("ws_url", "wss://openspeech.bytedance.com/api/v3/realtime/dialogue")
MODEL_VERSION = VOLC.get("model", "1.2.1.1")
SPEAKER = VOLC.get("speaker", "zh_female_xiaohe_jupiter_bigtts")

WEBSEARCH = VOLC.get("websearch", {})
WEBSEARCH_ENABLED = bool(WEBSEARCH.get("enabled", False))
WEBSEARCH_TYPE = WEBSEARCH.get("type", "web_custom_api")
WEBSEARCH_API_KEY = WEBSEARCH.get("api_key", "")
WEBSEARCH_RESULT_COUNT = int(WEBSEARCH.get("result_count", 5))

USER_LOCATION = AST.get("user_location", "中国北京")
BOT_NAME = AST.get("bot_name", "豆包")
SYSTEM_ROLE = (
    f"你是{BOT_NAME}，是家里小爱音箱上的智能语音助手。回答简洁、自然、口语化，像朋友聊天一样。"
    f"用户当前位于{USER_LOCATION}，当用户询问天气、气温、穿搭或本地信息且未指定城市时，"
    f"请默认直接联网查询并回答{USER_LOCATION}的情况，不要默认查询北京。"
)
SPEAKING_STYLE = AST.get("speaking_style", "语气自然、友好、简洁明快。")
HELLO_PCM_PATH = os.path.join(BASE_DIR, AST.get("hello_pcm_path", "hello_xiaohe.pcm"))
SAY_HELLO_FALLBACK = AST.get("say_hello_fallback", "在喔")
SESSION_IDLE_TIMEOUT = float(AST.get("session_idle_timeout", 25.0))

SERVER_HOST = SRV.get("host", "0.0.0.0")
SERVER_PORT = int(SRV.get("port", 4399))
MODELS_DIR = os.path.normpath(os.path.join(BASE_DIR, SRV.get("models_dir", "./models")))

# ==================== 协议常量 ====================
PROTOCOL_VERSION = 0x1
HEADER_SIZE = 0x1
HEADER_BYTE0 = (PROTOCOL_VERSION << 4) | HEADER_SIZE

MSG_FULL_CLIENT_REQ = 0x1
MSG_AUDIO_ONLY_REQ = 0x2
MSG_FULL_SERVER_RESP = 0x9
MSG_AUDIO_ONLY_RESP = 0xB
MSG_ERROR_INFO = 0xF

SER_RAW = 0x0
SER_JSON = 0x1
COMP_NONE = 0x0
COMP_GZIP = 0x1

EVT_START_CONN = 1
EVT_FINISH_CONN = 2
EVT_CONN_STARTED = 50
EVT_CONN_FAILED = 51
EVT_CONN_FINISHED = 52
EVT_START_SESSION = 100
EVT_FINISH_SESSION = 102
EVT_SESSION_STARTED = 150
EVT_SESSION_FINISHED = 152
EVT_SESSION_FAILED = 153
EVT_TASK_REQUEST = 200
EVT_SAY_HELLO = 300
EVT_TTS_RESPONSE = 352
EVT_TTS_ENDED = 359
EVT_ASR_INFO = 450
EVT_ASR_RESPONSE = 451
EVT_CHAT_RESPONSE = 550
EVT_CHAT_ENDED = 559
EVT_DIALOG_ERROR = 599

CONNECT_EVENTS = {EVT_START_CONN, EVT_FINISH_CONN, EVT_CONN_STARTED, EVT_CONN_FAILED, EVT_CONN_FINISHED}
CONNECT_SERVER_EVENTS = {EVT_CONN_STARTED, EVT_CONN_FAILED, EVT_CONN_FINISHED}


def build_frame(msg_type: int, serialization: int, event_id: int, payload: bytes, session_id: str | None = None) -> bytes:
    flags = 0x4
    header = bytes([
        HEADER_BYTE0,
        (msg_type << 4) | (flags & 0x0F),
        (serialization << 4) | COMP_NONE,
        0x00,
    ])
    parts = [header, struct.pack(">I", event_id)]
    if event_id not in CONNECT_EVENTS:
        sid_bytes = (session_id or "").encode("utf-8")
        parts.append(struct.pack(">I", len(sid_bytes)))
        parts.append(sid_bytes)
    parts.append(struct.pack(">I", len(payload)))
    parts.append(payload)
    return b"".join(parts)


def build_json_frame(event_id: int, obj: dict, session_id: str | None = None) -> bytes:
    raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    return build_frame(MSG_FULL_CLIENT_REQ, SER_JSON, event_id, raw, session_id)


def build_audio_frame(session_id: str, audio_bytes: bytes) -> bytes:
    return build_frame(MSG_AUDIO_ONLY_REQ, SER_RAW, EVT_TASK_REQUEST, audio_bytes, session_id)


def decode_frame(data: bytes) -> dict:
    if len(data) < 4:
        raise ValueError("frame too short")
    header_words = data[0] & 0x0F
    offset = header_words * 4
    b1, b2 = data[1], data[2]
    msg_type = (b1 >> 4) & 0x0F
    flags = b1 & 0x0F
    serialization = (b2 >> 4) & 0x0F
    compression = b2 & 0x0F

    frame = {
        "msg_type": msg_type,
        "flags": flags,
        "serialization": serialization,
        "event_id": None,
        "session_id": None,
        "error_code": None,
        "payload": b"",
    }

    if msg_type == MSG_ERROR_INFO:
        frame["error_code"] = struct.unpack_from(">I", data, offset)[0]
        offset += 4

    seq_bits = flags & 0x03
    if seq_bits in (0x01, 0x03):
        offset += 4

    if (flags & 0x04) == 0x04:
        frame["event_id"] = struct.unpack_from(">I", data, offset)[0]
        offset += 4

    eid = frame["event_id"]
    if eid is not None:
        if eid in CONNECT_SERVER_EVENTS:
            if offset + 4 <= len(data):
                cid_len = struct.unpack_from(">I", data, offset)[0]
                if len(data) - (offset + 4) >= cid_len + 4:
                    offset += 4 + cid_len
        elif eid not in CONNECT_EVENTS:
            sid_len = struct.unpack_from(">I", data, offset)[0]
            offset += 4
            if sid_len > 0:
                frame["session_id"] = data[offset:offset + sid_len].decode("utf-8", errors="ignore")
                offset += sid_len

    if offset + 4 <= len(data):
        payload_len = struct.unpack_from(">I", data, offset)[0]
        offset += 4
        payload = data[offset:offset + payload_len]
        if compression == COMP_GZIP and payload:
            payload = gzip.decompress(payload)
        frame["payload"] = payload

    return frame


class LocalKWS:
    def __init__(self, models_dir: str):
        kw_file = os.path.join(BASE_DIR, "keywords.txt")
        if not os.path.exists(kw_file):
            kw_file = os.path.join(models_dir, "keywords.txt")
        self.spotter = sherpa_onnx.KeywordSpotter(
            provider="cpu",
            num_threads=1,
            max_active_paths=8,
            keywords_score=2.0,
            keywords_threshold=0.15,
            num_trailing_blanks=0,
            keywords_file=kw_file,
            tokens=os.path.join(models_dir, "tokens.txt"),
            encoder=os.path.join(models_dir, "encoder.onnx"),
            decoder=os.path.join(models_dir, "decoder.onnx"),
            joiner=os.path.join(models_dir, "joiner.onnx"),
        )
        self.stream = self.spotter.create_stream()

    def feed(self, pcm_bytes: bytes) -> str | None:
        samples = np.frombuffer(pcm_bytes, dtype=np.int16).astype(np.float32) / 32768.0
        self.stream.accept_waveform(16000, samples)
        while self.spotter.is_ready(self.stream):
            self.spotter.decode_stream(self.stream)
            res = self.spotter.get_result(self.stream)
            if res:
                self.spotter.reset_stream(self.stream)
                return res.strip()
        return None

    def reset(self):
        self.spotter.reset_stream(self.stream)


class DoubaoBridge:
    def __init__(self, kws: LocalKWS):
        self.kws = kws
        self.xiaoai_ws = None
        self.xiaoai_send_lock = asyncio.Lock()
        self.pending_rpc: dict[str, asyncio.Future] = {}

        self.doubao_ws = None
        self.session_id: str | None = None
        self.in_session = False
        self.is_bot_speaking = False
        self._interrupt_flag = False
        self._last_xiaoai_wakeup = 0.0
        self._native_ignore_until = 0.0
        self.playback_end_time = 0.0
        self.last_activity = 0.0
        self.audio_in_queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=200)
        self.audio_out_queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=400)
        self._session_tasks: list[asyncio.Task] = []
        self._last_asr_text = ""

        self._hello_pcm = b""
        if os.path.exists(HELLO_PCM_PATH):
            with open(HELLO_PCM_PATH, "rb") as fp:
                raw_pcm = fp.read()
            self._hello_pcm = raw_pcm[44:] if raw_pcm.startswith(b"RIFF") else raw_pcm

    async def send_xiaoai(self, data):
        ws = self.xiaoai_ws
        if ws is None:
            return
        async with self.xiaoai_send_lock:
            await ws.send(data)

    async def call_xiaoai_rpc(self, command: str, payload=None, timeout=8.0):
        req_id = str(uuid.uuid4())
        req = {"Request": {"id": req_id, "command": command, "payload": payload}}
        fut = asyncio.get_running_loop().create_future()
        self.pending_rpc[req_id] = fut
        try:
            await self.send_xiaoai(json.dumps(req, ensure_ascii=False))
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self.pending_rpc.pop(req_id, None)

    async def abort_xiaoai(self):
        try:
            await self.call_xiaoai_rpc(
                "run_shell",
                "killall -9 miplayer mico_aivs_lab 2>/dev/null; mphelper pause >/dev/null 2>&1; ubus call mediaplayer player_play_operation '{\"action\":\"stop\"}' >/dev/null 2>&1; (sleep 1; /etc/init.d/mico_aivs_lab start >/dev/null 2>&1) &",
                timeout=5.0,
            )
        except Exception:
            pass

    async def on_xiaoai_hardware_wakeup(self):
        now = time.monotonic()
        if now < self._native_ignore_until or (now - self._last_xiaoai_wakeup) < 1.8:
            return
        self._last_xiaoai_wakeup = now
        asyncio.create_task(self.abort_xiaoai())
        if self.in_session:
            if self._is_speaker_playing():
                await self.interrupt_speaking("小爱同学")
        else:
            await self.start_doubao_session("小爱同学(硬件极速唤醒)")

    async def play_pcm_to_xiaoai(self, pcm_bytes: bytes):
        if not pcm_bytes or self.xiaoai_ws is None:
            return
        chunk_size = 2400
        for i in range(0, len(pcm_bytes), chunk_size):
            if not self.in_session or self._interrupt_flag:
                return
            chunk = pcm_bytes[i:i + chunk_size]
            now = time.monotonic()
            if self.playback_end_time > now + 0.12:
                await asyncio.sleep(self.playback_end_time - now - 0.12)
                if not self.in_session or self._interrupt_flag:
                    return
                now = time.monotonic()
            self.playback_end_time = max(now, self.playback_end_time) + (len(chunk) / 48000.0)
            stream_obj = {"id": str(uuid.uuid4()), "tag": "play", "bytes": list(chunk)}
            raw = json.dumps(stream_obj, separators=(",", ":")).encode("utf-8")
            await self.send_xiaoai(raw)

    def _is_speaker_playing(self) -> bool:
        return (not self._interrupt_flag) and (self.is_bot_speaking or (time.monotonic() < self.playback_end_time + 0.25))

    async def interrupt_speaking(self, trigger_kw: str):
        print(f"✋ 检测到打断词 [{trigger_kw}]，瞬间停止豆包播报！", flush=True)
        self._interrupt_flag = True
        self.is_bot_speaking = False
        self.playback_end_time = 0.0
        self.last_activity = time.monotonic()
        while not self.audio_out_queue.empty():
            try:
                self.audio_out_queue.get_nowait()
            except Exception:
                break
        try:
            await self.call_xiaoai_rpc("stop_play", None, timeout=2.0)
            await self.call_xiaoai_rpc(
                "start_play",
                {"pcm": "noop", "channels": 1, "bits_per_sample": 16, "sample_rate": 24000, "period_size": 360, "buffer_size": 1440},
                timeout=2.0,
            )
        except Exception:
            pass
        self._interrupt_flag = False

    async def start_doubao_session(self, keyword: str):
        if self.in_session:
            return
        self.in_session = True
        self.last_activity = time.monotonic()
        self.is_bot_speaking = False
        self._interrupt_flag = False
        self.playback_end_time = 0.0
        self._last_asr_text = ""
        while not self.audio_in_queue.empty():
            self.audio_in_queue.get_nowait()
        while not self.audio_out_queue.empty():
            self.audio_out_queue.get_nowait()

        print(f"🔥 唤醒成功 [{keyword}]，0ms 本地极速应答 + 并行连接豆包...", flush=True)
        log_chat("system", f"唤醒成功（{keyword}）")
        if self._hello_pcm:
            asyncio.create_task(self.play_pcm_to_xiaoai(self._hello_pcm))

        headers = {
            "X-Api-App-ID": APP_ID,
            "X-Api-Access-Key": ACCESS_TOKEN,
            "X-Api-Resource-Id": RESOURCE_ID,
            "X-Api-App-Key": APP_KEY,
        }
        try:
            ws = await websockets.connect(
                WS_URL,
                additional_headers=headers,
                max_size=16 * 1024 * 1024,
                ping_interval=20,
                ping_timeout=20,
            )
            self.doubao_ws = ws

            await ws.send(build_json_frame(EVT_START_CONN, {}))
            raw = await asyncio.wait_for(ws.recv(), timeout=8.0)
            f = decode_frame(raw)
            if f["event_id"] != EVT_CONN_STARTED:
                raise RuntimeError(f"StartConnection 失败: event={f['event_id']} payload={f['payload']}")

            sid = f"sid-{int(time.time() * 1000)}"
            self.session_id = sid
            extra = {
                "input_mod": "keep_alive",
                "model": MODEL_VERSION,
                "enable_music": False,
            }
            if WEBSEARCH_ENABLED and WEBSEARCH_API_KEY:
                extra["enable_volc_websearch"] = True
                extra["volc_websearch_type"] = WEBSEARCH_TYPE
                extra["volc_websearch_api_key"] = WEBSEARCH_API_KEY
                extra["volc_websearch_result_count"] = WEBSEARCH_RESULT_COUNT

            start_payload = {
                "dialog": {
                    "bot_name": BOT_NAME,
                    "system_role": SYSTEM_ROLE,
                    "speaking_style": SPEAKING_STYLE,
                    "extra": extra,
                },
                "tts": {
                    "speaker": SPEAKER,
                    "audio_config": {
                        "channel": 1,
                        "format": "pcm_s16le",
                        "sample_rate": 24000,
                    },
                },
            }
            await ws.send(build_json_frame(EVT_START_SESSION, start_payload, sid))
            raw = await asyncio.wait_for(ws.recv(), timeout=8.0)
            f = decode_frame(raw)
            if f["event_id"] != EVT_SESSION_STARTED:
                raise RuntimeError(f"StartSession 失败: event={f['event_id']} payload={f['payload']}")

            print(f"✅ 豆包实时语音会话已建立 (sid={sid})", flush=True)
            if (not self._hello_pcm) and SAY_HELLO_FALLBACK:
                await ws.send(build_json_frame(EVT_SAY_HELLO, {"content": SAY_HELLO_FALLBACK}, sid))

            self._session_tasks = [
                asyncio.create_task(self._doubao_recv_loop(ws)),
                asyncio.create_task(self._doubao_send_loop(ws, sid)),
                asyncio.create_task(self._audio_play_loop()),
                asyncio.create_task(self._idle_watchdog()),
            ]
        except Exception as e:
            print(f"❌ 豆包实时语音连接失败: {e}", flush=True)
            await self.stop_doubao_session("connect_failed")

    async def stop_doubao_session(self, reason: str = "done"):
        if not self.in_session and self.doubao_ws is None:
            return
        self.in_session = False
        self.is_bot_speaking = False
        ws = self.doubao_ws
        sid = self.session_id
        self.doubao_ws = None
        self.session_id = None

        for t in self._session_tasks:
            if not t.done():
                t.cancel()
        self._session_tasks.clear()

        if ws is not None:
            try:
                if sid:
                    await ws.send(build_json_frame(EVT_FINISH_SESSION, {}, sid))
                await ws.send(build_json_frame(EVT_FINISH_CONN, {}))
            except Exception:
                pass
            try:
                await ws.close()
            except Exception:
                pass

        self.kws.reset()
        print(f"👋 豆包会话已结束 ({reason})，回到离线待机（0 Token 消耗）", flush=True)

    async def _doubao_send_loop(self, ws, sid: str):
        try:
            while self.in_session and self.doubao_ws is ws:
                chunk = await self.audio_in_queue.get()
                if self._is_speaker_playing():
                    chunk = b"\x00" * len(chunk)
                await ws.send(build_audio_frame(sid, chunk))
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"⚠️ 发送音频异常: {e}", flush=True)
            asyncio.create_task(self.stop_doubao_session("send_error"))

    async def _audio_play_loop(self):
        try:
            while self.in_session:
                pcm = await self.audio_out_queue.get()
                await self.play_pcm_to_xiaoai(pcm)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"⚠️ 播放音频异常: {e}", flush=True)

    async def _idle_watchdog(self):
        try:
            while self.in_session:
                await asyncio.sleep(2.0)
                if not self._is_speaker_playing() and (time.monotonic() - self.last_activity) > SESSION_IDLE_TIMEOUT:
                    asyncio.create_task(self.stop_doubao_session("idle_timeout"))
                    return
        except asyncio.CancelledError:
            pass

    async def play_free_music(self, text: str):
        """使用 yt-dlp 免费全网搜索或本地曲库直推 LX06 播放完整版音乐（免 VIP）"""
        self._native_ignore_until = time.monotonic() + 8.0
        self._interrupt_flag = True
        self.is_bot_speaking = False
        while not self.audio_out_queue.empty():
            try:
                self.audio_out_queue.get_nowait()
            except Exception:
                break
        asyncio.create_task(self.stop_doubao_session("play_free_music"))

        query = music_player.extract_song_query(text)
        if not query:
            await self.forward_to_xiaoai_native(text)
            return

        if music_player.find_local_song(query) is None:
            print(f"🔍 正在全网免费搜歌（yt-dlp）: {query}", flush=True)
            asyncio.create_task(
                self.call_xiaoai_rpc("run_shell", f"/usr/sbin/tts_play.sh '正在为你找{query}' >/dev/null 2>&1 &", timeout=3.0)
            )

        url, song_name, cached = await music_player.resolve_song_url(text)
        if url:
            src_label = "本地曲库秒播" if cached else "全网免费下载"
            print(f"🎵 免费点歌成功 [{src_label}]: {song_name} -> {url}", flush=True)
            log_chat("action", f"免费点歌（{src_label}）：{song_name}")
            play_payload = json.dumps({"url": url, "type": 1}, ensure_ascii=False).replace("'", "'\\''")
            cmd = f"killall -9 miplayer 2>/dev/null; ubus call mediaplayer player_play_operation '{{\"action\":\"stop\"}}' >/dev/null 2>&1; (ubus call mediaplayer player_play_url '{play_payload}' >/dev/null 2>&1 || miplayer -f '{url}' >/dev/null 2>&1) &"
            await self.call_xiaoai_rpc("run_shell", cmd, timeout=5.0)
        else:
            print(f"⚠️ 全网搜歌未命中，自动回退酷狗播放: {text}", flush=True)
            await self.forward_to_xiaoai_native(text)

    @staticmethod
    def _is_sleep_command(text: str) -> bool:
        s = re.sub(r"[。！？!?，,\s]+", "", text)
        if len(s) > 10:
            return False
        return bool(re.search(r"^(休息|休息吧|去休息|去休息吧|先休息|你休息吧|退下|退下吧|拜拜|再见|闭嘴|安静|没事了|不用了|好了|行了|停下|停止)$", s))

    async def handle_sleep_command(self, text: str):
        print(f"💤 收到休息/退下指令: {text} -> 立即结束会话", flush=True)
        log_chat("action", f"收到休息指令，立即待机：{text}")
        self._interrupt_flag = True
        self.is_bot_speaking = False
        while not self.audio_out_queue.empty():
            try:
                self.audio_out_queue.get_nowait()
            except Exception:
                break
        asyncio.create_task(self.stop_doubao_session("user_sleep"))
        asyncio.create_task(
            self.call_xiaoai_rpc("run_shell", "/usr/sbin/tts_play.sh '好的' >/dev/null 2>&1 &", timeout=3.0)
        )

    @staticmethod
    def _is_free_music_request(text: str) -> bool:
        if "酷狗" in text:
            return False
        return bool(re.search(r"(播放|放一首|放首|放一曲|放歌|来一首|来首|听一首|听首|听.*歌|点一首|点歌)", text))

    async def forward_to_xiaoai_native(self, text: str):
        print(f"🎵 极速转交音箱底层（酷狗/米家）: {text}", flush=True)
        log_chat("action", f"转交酷狗/米家执行：{text}")
        self._native_ignore_until = time.monotonic() + 6.0
        self._interrupt_flag = True
        self.is_bot_speaking = False
        while not self.audio_out_queue.empty():
            try:
                self.audio_out_queue.get_nowait()
            except Exception:
                break
        safe_payload = json.dumps({"nlp": 1, "nlp_text": text, "tts": 1}, ensure_ascii=False).replace("'", "'\\''")
        cmd = f"ubus call mibrain ai_service '{safe_payload}' >/dev/null 2>&1 || (/etc/init.d/mico_aivs_lab start >/dev/null 2>&1; ubus call mibrain ai_service '{safe_payload}' >/dev/null 2>&1) &"
        asyncio.create_task(self.call_xiaoai_rpc("run_shell", cmd, timeout=5.0))
        asyncio.create_task(self.stop_doubao_session("forwarded_to_native"))

    @staticmethod
    def _is_native_device_command(text: str) -> bool:
        pattern = r"(酷狗|播放|放一首|放首|放歌|来一首|来首|听.*歌|听听|换一首|下一首|上一首|暂停播放|继续播放|停止播放|声音大|声音小|大点声|小点声|音量|定.*闹钟|设.*闹钟|打开.*(灯|空调|电视|风扇|窗帘|扫地机|插座)|关闭.*(灯|空调|电视|风扇|窗帘|扫地机|插座))"
        return bool(re.search(pattern, text))

    async def _doubao_recv_loop(self, ws):
        chat_buf = []
        try:
            async for raw in ws:
                if not isinstance(raw, bytes):
                    continue
                f = decode_frame(raw)
                eid = f["event_id"]

                if f["msg_type"] == MSG_ERROR_INFO or eid in (EVT_SESSION_FAILED, EVT_DIALOG_ERROR):
                    print(f"❌ 豆包服务端报错 (event={eid}, code={f['error_code']}): {f['payload'].decode(errors='ignore')}", flush=True)
                    asyncio.create_task(self.stop_doubao_session("server_error"))
                    return

                if eid == EVT_TTS_RESPONSE:
                    self.is_bot_speaking = True
                    self.last_activity = time.monotonic()
                    if f["payload"]:
                        try:
                            self.audio_out_queue.put_nowait(f["payload"])
                        except asyncio.QueueFull:
                            pass
                elif eid == EVT_TTS_ENDED:
                    self.is_bot_speaking = False
                    self.last_activity = time.monotonic()
                elif eid == EVT_ASR_INFO:
                    self.last_activity = time.monotonic()
                    self.is_bot_speaking = False
                    while not self.audio_out_queue.empty():
                        try:
                            self.audio_out_queue.get_nowait()
                        except Exception:
                            break
                elif eid == EVT_ASR_RESPONSE:
                    self.last_activity = time.monotonic()
                    try:
                        j = json.loads(f["payload"].decode("utf-8"))
                        results = j.get("results", [])
                        if results:
                            txt = results[0].get("text", "")
                            is_interim = results[0].get("is_interim", True)
                            if txt and not is_interim and txt != self._last_asr_text:
                                self._last_asr_text = txt
                                print(f"💬 我说：{txt}", flush=True)
                                log_chat("user", txt)
                                if self._is_sleep_command(txt):
                                    asyncio.create_task(self.handle_sleep_command(txt))
                                    return
                                if self._is_free_music_request(txt):
                                    asyncio.create_task(self.play_free_music(txt))
                                    return
                                if self._is_native_device_command(txt):
                                    asyncio.create_task(self.forward_to_xiaoai_native(txt))
                                    return
                    except Exception:
                        pass
                elif eid == EVT_CHAT_RESPONSE:
                    self.last_activity = time.monotonic()
                    try:
                        j = json.loads(f["payload"].decode("utf-8"))
                        content = j.get("content", "")
                        if content:
                            chat_buf.append(content)
                    except Exception:
                        pass
                elif eid == EVT_CHAT_ENDED:
                    if chat_buf:
                        reply = "".join(chat_buf)
                        print(f"🤖 豆包：{reply}", flush=True)
                        log_chat("assistant", reply)
                        chat_buf.clear()
                elif eid == EVT_SESSION_FINISHED:
                    asyncio.create_task(self.stop_doubao_session("session_finished"))
                    return
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"⚠️ 豆包接收连接断开: {e}", flush=True)
            asyncio.create_task(self.stop_doubao_session("recv_closed"))

    async def handle_xiaoai_connection(self, ws):
        self.xiaoai_ws = ws
        print(f"✅ 小爱音箱已连接: {ws.remote_address}", flush=True)

        async def init_speaker():
            await asyncio.sleep(1.0)
            try:
                await self.call_xiaoai_rpc("run_shell", "/usr/sbin/tts_play.sh '豆包实时语音已连接'")
                await self.call_xiaoai_rpc(
                    "start_recording",
                    {"pcm": "noop", "channels": 1, "bits_per_sample": 16, "sample_rate": 16000, "period_size": 360, "buffer_size": 1440},
                )
                await self.call_xiaoai_rpc(
                    "start_play",
                    {"pcm": "noop", "channels": 1, "bits_per_sample": 16, "sample_rate": 24000, "period_size": 360, "buffer_size": 1440},
                )
                print("🎙️ 音箱麦克风(16kHz)与扬声器(24kHz)已接管就绪！", flush=True)
            except Exception as e:
                print(f"⚠️ 初始化音箱通道异常: {e}", flush=True)

        init_task = asyncio.create_task(init_speaker())
        got_first_audio = False
        try:
            async for message in ws:
                if isinstance(message, bytes):
                    try:
                        stream = json.loads(message.decode("utf-8"))
                        if stream.get("tag") == "record":
                            pcm = bytes(stream.get("bytes", []))
                            if not pcm:
                                continue
                            if not got_first_audio:
                                got_first_audio = True
                                print(f"🎧 已收到音箱麦克风实时音频流 ({len(pcm)} bytes/帧)", flush=True)
                            if self.in_session:
                                if self._is_speaker_playing():
                                    kw = self.kws.feed(pcm)
                                    if kw:
                                        asyncio.create_task(self.interrupt_speaking(kw))
                                try:
                                    self.audio_in_queue.put_nowait(pcm)
                                except asyncio.QueueFull:
                                    pass
                            else:
                                kw = self.kws.feed(pcm)
                                if kw:
                                    asyncio.create_task(self.start_doubao_session(kw))
                    except Exception:
                        pass
                elif isinstance(message, str):
                    try:
                        msg = json.loads(message)
                    except Exception:
                        continue
                    if "Response" in msg:
                        resp = msg["Response"]
                        fut = self.pending_rpc.get(resp.get("id"))
                        if fut and not fut.done():
                            fut.set_result(resp)
                    elif "Request" in msg:
                        req = msg["Request"]
                        if req.get("command") == "get_version":
                            await self.send_xiaoai(json.dumps({"Response": {"id": req.get("id", "0"), "data": "1.0.0"}}))
                    elif "Event" in msg:
                        ev = msg["Event"]
                        if isinstance(ev, dict) and ev.get("event") == "instruction":
                            data = ev.get("data")
                            if isinstance(data, dict) and data.get("NewLine"):
                                try:
                                    line = json.loads(data["NewLine"])
                                    hdr = line.get("header") or {}
                                    pl = line.get("payload") or {}
                                    if hdr.get("namespace") == "SpeechRecognizer" and hdr.get("name") == "RecognizeResult":
                                        results = pl.get("results") or []
                                        txt = results[0].get("text", "") if results else ""
                                        if not txt and not pl.get("is_vad_begin"):
                                            asyncio.create_task(self.on_xiaoai_hardware_wakeup())
                                        elif txt and pl.get("is_final"):
                                            if time.monotonic() >= self._native_ignore_until:
                                                asyncio.create_task(self.abort_xiaoai())
                                except Exception:
                                    pass
        except Exception as e:
            print(f"❌ 音箱连接异常: {e}", flush=True)
        finally:
            init_task.cancel()
            await self.stop_doubao_session("xiaoai_disconnected")
            if self.xiaoai_ws is ws:
                self.xiaoai_ws = None
            print("❌ 小爱音箱已断开连接", flush=True)


async def main():
    music_player.start_music_http_server()
    print("🚀 正在加载本地离线唤醒模型 (sherpa-onnx)...", flush=True)
    kws = LocalKWS(MODELS_DIR)
    bridge = DoubaoBridge(kws)

    async with websockets.serve(
        bridge.handle_xiaoai_connection,
        SERVER_HOST,
        SERVER_PORT,
        max_size=16 * 1024 * 1024,
        ping_interval=20,
        ping_timeout=20,
    ):
        print(f'✅ 豆包实时语音服务端已启动: "{SERVER_HOST}:{SERVER_PORT}"', flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
