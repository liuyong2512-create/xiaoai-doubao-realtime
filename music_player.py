"""
小爱音箱 Pro (LX06) 高性能智能音乐检索与流式播放引擎（V2 深度性能优化版）
核心性能架构：
  1. 拆除全局串行网络锁 -> 分离 Cookie 锁 + HTTPAdapter 大连接池 + 2 路有限并行候选解析
  2. 音频首段预缓冲与上游连接复用 -> 探测即以 Range: 0- 预缓冲 128KB 并保留活跃连接，音箱来拉流 0ms 吐出首包
  3. 四级缓存系统（严格按模式/歌手/歌名/版本/时长隔离）：
     - L1：当前会话内存（直链、预缓冲首段、多分P队列、下一首预加载）
     - L2：搜索结果缓存（600s TTL + in-flight 并发合并防重）
     - L3：长期本地索引（D:\\open-xiaoai\\music_index.json，重启有效，跳过搜索与详情直取 playurl）
     - L4：本地单曲缓存（用户自有音乐与 .auto_cache 隔离，500MB LRU 自动淘汰，绝不误删用户文件）
  4. B站异常精准分类（-404 30分钟失败缓存 / 412 退避刷新 Cookie / 网络超时）与备用源智能延迟并行调度
  5. 17 项高精度性能追踪（PerfTrace），严格脱敏不记录密钥/Cookie/完整签名 URL
"""
import asyncio
import atexit
import concurrent.futures
import dataclasses
import functools
import http.server
import json
import math
import os
import random
import re
import shutil
import signal
import socket
import socketserver
import subprocess
import threading
import time
import urllib.parse
import uuid
from typing import Any, Optional

import requests
from requests.adapters import HTTPAdapter
import yt_dlp

try:
    from pypinyin import lazy_pinyin as _lazy_pinyin
except Exception:
    _lazy_pinyin = None

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MUSIC_DIR = os.path.join(BASE_DIR, "music")
AUTO_CACHE_DIR = os.path.join(MUSIC_DIR, ".auto_cache")
STATE_FILE = os.path.join(BASE_DIR, "music_state.json")
INDEX_FILE = os.path.join(BASE_DIR, "music_index.json")
MUSIC_HTTP_PORT = 4398
AUDIO_EXTS = (".m4a", ".mp3", ".aac", ".wav", ".flac", ".ogg")
MAX_CACHE_FILE_BYTES = 20 * 1024 * 1024   # 单文件超过 20MB 纯流式播放，不落盘
MAX_AUTO_CACHE_BYTES = 500 * 1024 * 1024  # L4 自动缓存总容量上限 500MB（LRU 淘汰）
STREAM_IDLE_TTL = 180.0                   # L1 直链缓存 180 秒
FFMPEG_BIN = shutil.which("ffmpeg") or "" # 本机 ffmpeg，用于零转码实时拆包 DASH fMP4 -> ADTS AAC

_http_started = False
_STREAM_REGISTRY: dict[str, dict] = {}
_STREAM_LOCK = threading.Lock()
_SEARCH_CACHE: dict[tuple, dict] = {}     # L2: cache_key -> {"until": ts, "items": [...]}
_SEARCH_INFLIGHT: dict[tuple, concurrent.futures.Future] = {}
_SEARCH_LOCK = threading.Lock()
_SEARCH_CACHE_TTL = 600.0                 # L2 搜索缓存 10 分钟
_FAILED_BVIDS: dict[str, tuple[float, str]] = {}  # bvid -> (expire_ts, reason)
_FAILED_LOCK = threading.Lock()
_LOCAL_CMD_HANDLER = None

# 近期音乐源健康统计（用于智能调度）
_SOURCE_STATS = {
    "bili": {"ok": 0, "fail": 0, "avg_ms": 1500.0, "backoff_until": 0.0},
    "yt": {"ok": 0, "fail": 0, "avg_ms": 6000.0, "backoff_until": 0.0},
}
_STATS_LOCK = threading.Lock()

# 共享线程池（2 路并行候选解析 + 预检索/预加载独立池）
_PARSE_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix="bili_parse")
_BG_POOL = concurrent.futures.ThreadPoolExecutor(max_workers=4, thread_name_prefix="music_bg")


def set_local_cmd_handler(fn):
    global _LOCAL_CMD_HANDLER
    _LOCAL_CMD_HANDLER = fn


# ==================== 高精度性能与真实播放阶段监控（未采集一律为 None，脱敏） ====================
@dataclasses.dataclass
class PerfTrace:
    req_id: str = ""
    token: str = ""
    raw_text: str = ""
    t_wakeup: Optional[float] = None
    t_first_intent: Optional[float] = None
    t_presearch_start: Optional[float] = None
    t_asr_final: Optional[float] = None
    t_search_completed: Optional[float] = None
    t_url_ready: Optional[float] = None
    t_play_cmd_sent: Optional[float] = None
    t_speaker_req: Optional[float] = None
    t_upstream_first_byte: Optional[float] = None
    t_proxy_first_byte: Optional[float] = None
    t_player_playing: Optional[float] = None
    t_playback_progressing: Optional[float] = None
    wait_ms: Optional[float] = None
    intent_parse_ms: Optional[float] = None
    cache_hit: bool = False
    cache_level: str = ""  # "L1" | "L2" | "L3" | "L4" | ""
    bili_search_ms: Optional[float] = None
    bili_view_ms: Optional[float] = None
    bili_playurl_ms: Optional[float] = None
    source: str = ""
    mode: str = ""
    title: str = ""
    stream_mode: str = ""  # "adts_remux" | "direct_stream" | "local_file"
    cdn_hdr_ms: Optional[float] = None
    first_adts_ms: Optional[float] = None
    raw_query: str = ""
    corrected_query: str = ""
    fallback_reason: str = ""
    http_req_count: int = 0
    bytes_sent: int = 0
    state: str = "INIT"    # SEARCH_COMPLETED | URL_READY | PLAY_COMMAND_SENT | SPEAKER_REQUESTED | PROXY_FIRST_BYTE | PLAYBACK_PROGRESSING | PLAYBACK_FAILED | PLAYBACK_CANCELLED

    def to_summary_dict(self) -> dict:
        base = self.t_asr_final or self.t_first_intent or self.t_play_cmd_sent
        def rel_ms(t: Optional[float]) -> Optional[float]:
            if t is None or base is None:
                return None
            return round((t - base) * 1000.0, 1)
        def delta_ms(t1: Optional[float], t2: Optional[float]) -> Optional[float]:
            if t1 is None or t2 is None:
                return None
            return round((t2 - t1) * 1000.0, 1)
        return {
            "req_id": self.req_id,
            "token": self.token,
            "state": self.state,
            "mode": self.mode,
            "source": self.source,
            "stream_mode": self.stream_mode,
            "cache_hit": self.cache_hit,
            "cache_level": self.cache_level or None,
            "wait_ms": round(self.wait_ms, 1) if self.wait_ms is not None else None,
            "intent_parse_ms": round(self.intent_parse_ms, 2) if self.intent_parse_ms is not None else None,
            "bili_search_ms": round(self.bili_search_ms, 1) if self.bili_search_ms is not None else None,
            "bili_view_ms": round(self.bili_view_ms, 1) if self.bili_view_ms is not None else None,
            "bili_playurl_ms": round(self.bili_playurl_ms, 1) if self.bili_playurl_ms is not None else None,
            "cmd_sent_rel_ms": rel_ms(self.t_play_cmd_sent),
            "cmd_to_spk_req_ms": delta_ms(self.t_play_cmd_sent, self.t_speaker_req),
            "spk_req_to_upstream_fb_ms": delta_ms(self.t_speaker_req, self.t_upstream_first_byte),
            "spk_req_to_proxy_fb_ms": delta_ms(self.t_speaker_req, self.t_proxy_first_byte),
            "cdn_hdr_ms": round(self.cdn_hdr_ms, 1) if self.cdn_hdr_ms is not None else None,
            "first_adts_ms": round(self.first_adts_ms, 1) if self.first_adts_ms is not None else None,
            "raw_query": self.raw_query or None,
            "corrected_query": self.corrected_query or None,
            "fallback_reason": self.fallback_reason or None,
            "total_to_proxy_fb_ms": rel_ms(self.t_proxy_first_byte),
            "total_to_progressing_ms": rel_ms(self.t_playback_progressing),
            "http_req_count": self.http_req_count,
            "bytes_sent": self.bytes_sent,
        }

    def format_log(self) -> str:
        d = self.to_summary_dict()
        return (
            f"📊 [PERF req={d['req_id']} state={d['state']}] mode={d['mode']} src={d['source']} "
            f"stream={d['stream_mode']} cache={d['cache_level'] or 'MISS'} "
            f"search={d['bili_search_ms']}ms view={d['bili_view_ms']}ms playurl={d['bili_playurl_ms']}ms "
            f"cmd={d['cmd_sent_rel_ms']}ms cmd->req={d['cmd_to_spk_req_ms']}ms "
            f"req->fb={d['spk_req_to_proxy_fb_ms']}ms total_fb={d['total_to_proxy_fb_ms']}ms "
            f"reqs={d['http_req_count']} bytes={d['bytes_sent']}"
        )


_ACTIVE_TRACES: dict[str, PerfTrace] = {}


def register_trace(trace: PerfTrace):
    _ACTIVE_TRACES[trace.req_id] = trace
    if len(_ACTIVE_TRACES) > 50:
        _ACTIVE_TRACES.pop(next(iter(_ACTIVE_TRACES)), None)


def get_trace(req_id: str) -> Optional[PerfTrace]:
    return _ACTIVE_TRACES.get(req_id)


# ==================== 歌手/主题/过滤词典 ====================
KNOWN_ARTISTS = {
    "周杰伦", "林俊杰", "刘德华", "邓紫棋", "beyond", "陈奕迅", "张学友", "王菲",
    "毛不易", "薛之谦", "许嵩", "汪苏泷", "周深", "李荣浩", "张杰", "孙燕姿",
    "蔡依林", "五月天", "周传雄", "刀郎", "凤凰传奇", "伍佰", "谭咏麟", "张国荣",
    "王杰", "张惠妹", "林忆莲", "陶喆", "王力宏", "任贤齐", "许巍", "朴树",
    "赵雷", "陈粒", "张信哲", "梁静茹", "田馥甄", "莫文蔚", "李宗盛", "罗大佑",
    "张韶涵", "李健", "那英", "韩红", "谭维维", "郁可唯", "张靓颖", "林宥嘉",
    "方大同", "华晨宇", "胡彦斌", "李克勤", "陈慧娴", "梅艳芳", "黎明", "郭富城",
    "黄家驹", "谢霆锋", "容祖儿", "杨千嬅", "古巨基", "郑伊健", "陈小春", "李宇春",
    "告五人", "房东的猫", "万能青年旅店", "痛仰", "新裤子", "草东没有派对", "逃跑计划",
    "周华健", "齐秦", "童安格", "费玉清", "邓丽君", "蔡琴", "降央卓玛", "云朵",
    "张宇", "郑智化", "姜育恒", "苏芮", "孟庭苇", "卓依婷", "阿杜", "光良", "品冠",
    "杨宗纬", "萧敬腾", "潘玮柏", "吴克群", "张震岳", "热狗", "庞龙", "郑源", "欢子",
    "孙露", "雷婷", "谭艳", "陈瑞", "冷漠", "庄心妍", "海来阿木", "王琪", "云菲菲",
    "taylor swift", "adele", "justin bieber", "ed sheeran", "coldplay", "linkin park",
    "michael jackson", "westlife", "backstreet boys", "maroon 5", "bruno mars",
}

THEME_KEYWORDS = (
    "80年代", "90年代", "00年代", "70年代", "八十年代", "九十年代", "经典老歌", "怀旧金曲",
    "怀旧老歌", "老歌", "粤语经典", "粤语歌", "粤语老歌", "粤语", "闽南语", "英文歌",
    "欧美经典", "日文歌", "抖音热门", "抖音热歌", "抖音神曲", "网红歌曲", "网络热歌",
    "开车", "车载", "睡眠", "助眠", "哄睡", "轻音乐", "纯音乐", "钢琴曲", "古筝",
    "儿童歌曲", "儿歌", "宝宝", "摇篮曲", "胎教", "睡前故事", "伤感", "疗愈", "治愈",
    "励志", "运动", "健身", "跑步", "咖啡厅", "学习", "专注", "白噪音", "民谣", "摇滚",
    "说唱", "古风", "国风", "草原", "广场舞", "戏曲", "相声", "评书", "怀旧",
)

MEDLEY_KEYWORDS = ("串烧", "联唱", "混音", "dj", "慢摇", "电音串烧", "连唱")
CONCERT_KEYWORDS = ("演唱会", "巡回演唱会", "巡演", "红馆演唱会", "鸟巢演唱会")
COLLECTION_KEYWORDS = ("合集", "精选", "歌单", "连续播放", "全集", "金曲集", "百首", "50首", "100首", "经典歌曲")

NON_ORIGINAL_WORDS = (
    "翻唱", "伴奏", "教程", "教学", "纯音乐", "钢琴", "合集", "串烧", "联唱", "混剪",
    "盘点", "歌单", "循环", "反应", "reaction", "cover", "加速", "慢速", "降调", "升调",
    "现场", "live", "remix", "dj", "慢摇", "鬼畜", "恶搞", "解说", "乐评", "测评",
    "卡拉ok", "ktv", "吉他弹唱", "尤克里里", "架子鼓", "二胡", "古筝", "笛子", "萨克斯",
    "ai翻唱", "ai演唱", "琴谱", "扒谱", "光遇", "简谱", "指弹", "口琴", "卡林巴",
    "鼓谱", "吉他谱", "贝斯谱", "乐谱", "动态谱",
)

IRRELEVANT_COLLECTION_WORDS = (
    "解说", "排行解说", "排行榜解说", "教学", "教程", "影视剪辑", "鬼畜", "反应",
    "reaction", "测评", "开箱", "vlog", "游戏", "采访", "访谈", "新闻", "八卦",
)


@dataclasses.dataclass
class MusicIntent:
    action: str  # "play" | "control"
    mode: str = "single"
    raw_text: str = ""
    query: str = ""
    artist: str = ""
    song: str = ""
    search_keyword: str = ""
    version_pref: str = ""  # "" | "original" | "cover" | "live" | "dj" | "instrumental"
    target_duration_sec: int = 0
    timer_sec: int = 0

    def cache_key(self) -> tuple:
        return (
            self.mode,
            self.artist.casefold(),
            self.song.casefold(),
            self.query.casefold(),
            self.version_pref,
            self.target_duration_sec,
        )


@dataclasses.dataclass
class PlayResult:
    ok: bool
    mode: str
    query: str
    search_keyword: str
    source: str = ""  # "B站" | "YouTube" | "本地缓存" | "原生酷狗"
    url: str = ""
    title: str = ""
    duration_sec: int = 0
    bvid: str = ""
    cid: int = 0
    search_time: float = 0.0
    parse_time: float = 0.0
    first_byte_time: float = 0.0
    cached: bool = False
    cache_level: str = ""  # "L1" | "L2" | "L3" | "L4" | ""
    is_multipart: bool = False
    part_index: int = 0
    part_total: int = 1
    chapters: list = dataclasses.field(default_factory=list)
    codec: str = ""
    bandwidth: int = 0
    token: str = ""
    error: str = ""


# ==================== 中文数字与时长解析 ====================
def _cn_to_num(s: str) -> float:
    s = s.strip()
    if not s:
        return 0.0
    if re.fullmatch(r"\d+(\.\d+)?", s):
        return float(s)
    special = {"半": 0.5, "一": 1, "两": 2, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}
    if s in special:
        return float(special[s])
    if "个半" in s:
        base = s.replace("个半", "")
        return _cn_to_num(base or "一") + 0.5
    digits = {"零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}
    if "十" in s:
        parts = s.split("十", 1)
        tens = digits.get(parts[0], 1) if parts[0] else 1
        ones = digits.get(parts[1], 0) if parts[1] else 0
        return float(tens * 10 + ones)
    return 0.0


def _parse_duration_seconds(text: str) -> tuple[int, str]:
    patterns = [
        (r"([一二两三四五六七八九十半\d]+(?:个半)?)\s*(?:个)?(?:小时|钟头)", 3600),
        (r"([一二两三四五六七八九十半\d]+)\s*(?:分钟|分)", 60),
    ]
    for pat, unit in patterns:
        m = re.search(pat, text)
        if m:
            val = _cn_to_num(m.group(1))
            if val > 0:
                return int(val * unit), m.group(0)
    return 0, ""


# ==================== L3 长期本地索引（重启有效，不存过期签名直链） ====================
class LocalMediaIndex:
    """持久化保存成功解析过的 bvid/cid/标题/时长/分集结构，下次直接跳过搜索与视频详情"""
    def __init__(self, path: str = INDEX_FILE):
        self.path = path
        self.lock = threading.Lock()
        self.data: dict[str, dict] = {"by_intent": {}, "by_bvid": {}}
        self._load()

    def _load(self):
        try:
            if os.path.exists(self.path):
                with open(self.path, "r", encoding="utf-8") as fp:
                    loaded = json.load(fp)
                if isinstance(loaded, dict):
                    self.data["by_intent"] = loaded.get("by_intent") or {}
                    self.data["by_bvid"] = loaded.get("by_bvid") or {}
        except Exception:
            pass

    def _save(self):
        try:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fp:
                json.dump(self.data, fp, ensure_ascii=False, indent=2)
            os.replace(tmp, self.path)
        except Exception:
            pass

    @staticmethod
    def _intent_str_key(intent: MusicIntent) -> str:
        return "|".join(str(x) for x in intent.cache_key())

    def get_by_intent(self, intent: MusicIntent) -> Optional[dict]:
        # 仅单曲、演唱会、指定时长支持 L3 直达（歌手合集/串烧/主题歌单需要多样性轮换，不锁死单条）
        if intent.mode not in ("single", "concert", "timed_content"):
            return None
        key = self._intent_str_key(intent)
        with self.lock:
            rec = self.data["by_intent"].get(key)
            if rec and rec.get("bvid") and rec.get("cid"):
                return dict(rec)
        return None

    def get_by_bvid(self, bvid: str) -> Optional[dict]:
        if not bvid:
            return None
        with self.lock:
            rec = self.data["by_bvid"].get(bvid)
            return dict(rec) if rec else None

    def put(self, intent: MusicIntent, result: PlayResult, queue_items: list[dict] | None = None):
        if not result.bvid or not result.cid or result.source != "B站":
            return
        now = time.time()
        bvid_rec = {
            "bvid": result.bvid,
            "cid": result.cid,
            "title": result.title,
            "duration": result.duration_sec,
            "is_multipart": result.is_multipart,
            "part_total": result.part_total,
            "queue_items": (queue_items or [])[:100] if result.is_multipart else [],
            "chapters": (result.chapters or [])[:50],
            "updated_at": now,
        }
        with self.lock:
            self.data["by_bvid"][result.bvid] = bvid_rec
            if len(self.data["by_bvid"]) > 400:
                oldest = sorted(self.data["by_bvid"].items(), key=lambda x: x[1].get("updated_at", 0))[:80]
                for k, _ in oldest:
                    self.data["by_bvid"].pop(k, None)

            if intent.mode in ("single", "concert", "timed_content"):
                ikey = self._intent_str_key(intent)
                self.data["by_intent"][ikey] = {
                    "bvid": result.bvid,
                    "cid": result.cid,
                    "title": result.title,
                    "duration": result.duration_sec,
                    "mode": intent.mode,
                    "query": intent.query,
                    "updated_at": now,
                }
                if len(self.data["by_intent"]) > 400:
                    oldest = sorted(self.data["by_intent"].items(), key=lambda x: x[1].get("updated_at", 0))[:80]
                    for k, _ in oldest:
                        self.data["by_intent"].pop(k, None)
            self._save()

    def invalidate_bvid(self, bvid: str):
        if not bvid:
            return
        with self.lock:
            self.data["by_bvid"].pop(bvid, None)
            dead_keys = [k for k, v in self.data["by_intent"].items() if v.get("bvid") == bvid]
            for k in dead_keys:
                self.data["by_intent"].pop(k, None)
            self._save()


MEDIA_INDEX = LocalMediaIndex()


# ==================== 播放记忆与历史管理 ====================
class PlaybackMemory:
    def __init__(self, path: str = STATE_FILE):
        self.path = path
        self.lock = threading.Lock()
        self.data: dict[str, Any] = {
            "last_song": None,
            "last_collection": None,
            "last_any": None,
            "recent_history": [],
            "played_bvids": {},
            "frequent_index": {},
            "learned_artists": [],
        }
        self._load()

    def _load(self):
        try:
            if os.path.exists(self.path):
                with open(self.path, "r", encoding="utf-8") as fp:
                    loaded = json.load(fp)
                if isinstance(loaded, dict):
                    self.data.update(loaded)
        except Exception:
            pass

    def _save(self):
        try:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fp:
                json.dump(self.data, fp, ensure_ascii=False, indent=2)
            os.replace(tmp, self.path)
        except Exception:
            pass

    def is_known_artist(self, name: str) -> bool:
        low = name.strip().casefold()
        if not low:
            return False
        if low in KNOWN_ARTISTS:
            return True
        return low in {a.casefold() for a in self.data.get("learned_artists", [])}

    def record_play(self, intent: MusicIntent, result: PlayResult, queue_items: list[dict] | None = None):
        with self.lock:
            now = time.time()
            entry = {
                "ts": now,
                "mode": intent.mode,
                "raw_text": intent.raw_text,
                "query": intent.query,
                "artist": intent.artist,
                "song": intent.song,
                "search_keyword": result.search_keyword,
                "source": result.source,
                "title": result.title,
                "bvid": result.bvid,
                "cid": result.cid,
                "duration_sec": result.duration_sec,
                "part_index": result.part_index,
                "part_total": result.part_total,
                "position_sec": 0,
                "chapters": result.chapters[:50] if result.chapters else [],
                "queue_size": len(queue_items) if queue_items else 1,
            }
            self.data["last_any"] = entry
            if intent.mode == "single":
                self.data["last_song"] = entry
            else:
                self.data["last_collection"] = entry

            if result.bvid:
                self.data.setdefault("played_bvids", {})[result.bvid] = now
                if len(self.data["played_bvids"]) > 200:
                    oldest = sorted(self.data["played_bvids"].items(), key=lambda x: x[1])[:50]
                    for k, _ in oldest:
                        self.data["played_bvids"].pop(k, None)

            hist = self.data.setdefault("recent_history", [])
            hist.insert(0, entry)
            del hist[50:]

            idx_key = f"{intent.mode}:{intent.query.casefold()}"
            freq = self.data.setdefault("frequent_index", {})
            rec = freq.get(idx_key, {"count": 0})
            rec.update({
                "mode": intent.mode,
                "query": intent.query,
                "artist": intent.artist,
                "song": intent.song,
                "bvid": result.bvid,
                "title": result.title,
                "count": rec.get("count", 0) + 1,
                "last_ts": now,
            })
            freq[idx_key] = rec

            if intent.artist and not self.is_known_artist(intent.artist) and len(intent.artist) <= 8:
                self.data.setdefault("learned_artists", []).append(intent.artist)

            self._save()

    def update_progress(self, position_sec: int, part_index: Optional[int] = None):
        with self.lock:
            last_any = self.data.get("last_any")
            if last_any:
                last_any["position_sec"] = max(0, int(position_sec))
                if part_index is not None:
                    last_any["part_index"] = part_index
                for key in ("last_collection", "last_song"):
                    it = self.data.get(key)
                    if it and it.get("bvid") and it.get("bvid") == last_any.get("bvid"):
                        it["position_sec"] = max(0, int(position_sec))
                        if part_index is not None:
                            it["part_index"] = part_index
            self._save()

    def recent_play_penalty(self, bvid: str) -> float:
        if not bvid:
            return 0.0
        ts = self.data.get("played_bvids", {}).get(bvid)
        if not ts:
            return 0.0
        age = time.time() - ts
        if age < 600:
            return 35.0
        if age < 3600:
            return 22.0
        if age < 86400:
            return 12.0
        return 4.0

    def get_last_song(self) -> Optional[dict]:
        return self.data.get("last_song") or self.data.get("last_any")

    def get_last_collection(self) -> Optional[dict]:
        return self.data.get("last_collection") or self.data.get("last_any")

    def get_recent_songs(self, limit: int = 10) -> list[dict]:
        return list(self.data.get("recent_history", [])[:limit])


MEMORY = PlaybackMemory()


# ==================== 当前播放队列与状态管理（L1 会话缓存） ====================
class PlaybackSessionState:
    def __init__(self):
        self.lock = threading.Lock()
        self.current_intent: Optional[MusicIntent] = None
        self.current_result: Optional[PlayResult] = None
        self.candidates: list[dict] = []
        self.candidate_idx: int = 0
        self.queue: list[dict] = []
        self.queue_idx: int = 0
        self.play_mode: str = "order"
        self.chapters: list[dict] = []
        self.chapter_idx: int = 0
        self.started_at: float = 0.0
        self.base_position_sec: int = 0
        self.is_playing: bool = False
        self.is_paused: bool = False
        self.request_seq: int = 0
        self._preloaded: dict[tuple[str, int], str] = {}

    def next_seq(self) -> int:
        with self.lock:
            self.request_seq += 1
            return self.request_seq

    def is_latest(self, seq: int) -> bool:
        return seq == self.request_seq

    def estimated_position(self) -> int:
        if not self.is_playing or self.is_paused or self.started_at <= 0:
            return self.base_position_sec
        return self.base_position_sec + int(time.monotonic() - self.started_at)


PLAY_STATE = PlaybackSessionState()


# ==================== 本地毫秒级意图识别引擎 ====================
def clean_utterance(text: str) -> str:
    s = (text or "").strip()
    s = re.sub(r"^(在我|在喔|在呢|带我|在哪|算了|不用了|换一个|帮我|请帮我|给我)[，,\s]*", "", s)
    s = re.sub(r"[。！？!?，,、]+$", "", s).strip()
    return s


def _detect_artist_in_text(text: str) -> str:
    low = text.casefold()
    matches = [a for a in KNOWN_ARTISTS if a in low]
    for a in MEMORY.data.get("learned_artists", []):
        if a.casefold() in low:
            matches.append(a)
    if not matches:
        return ""
    matches.sort(key=len, reverse=True)
    best = matches[0]
    m = re.search(re.escape(best), text, flags=re.IGNORECASE)
    return m.group(0) if m else best


def parse_music_intent(raw_text: str) -> Optional[MusicIntent]:
    """纯本地规则解析用户自然语言音乐意图（耗时 < 0.2ms）"""
    s = clean_utterance(raw_text)
    if not s:
        return None
    compact = re.sub(r"\s+", "", s)

    # 1. 优先识别“定时停止播放”
    if re.search(r"(后|之后).{0,3}(停止播放|关闭音乐|停止音乐|关掉音乐|暂停播放|停止|关掉)", compact):
        sec, _ = _parse_duration_seconds(compact)
        if sec > 0:
            return MusicIntent(action="control", mode="sleep_timer", raw_text=raw_text, timer_sec=sec)

    # 2. 音乐语音控制指令
    control_rules = [
        (r"^(继续播放上次的合集|接着放上次的合集|继续听上次的合集)$", "resume_last_collection"),
        (r"^(继续播放上次的歌|接着放上次的歌|继续听上次的歌|继续上次的歌)$", "resume_last_song"),
        (r"^(播放最近听过的歌|听最近听过的歌|放最近听过的歌|播放历史记录)$", "play_recent"),
        (r"^(换一个合集|换个合集|换一批歌|换一组合集|换个歌单|换一个歌单)$", "switch_collection"),
        (r"^(换个版本|换一个版本)$", "switch_version"),
        (r"^(播放原唱|听原唱|放原唱|换原唱)$", "play_original"),
        (r"^(播放翻唱版本|播放翻唱|听翻唱|放翻唱|换翻唱)$", "play_cover"),
        (r"^(单曲循环|开启单曲循环|循环播放这首歌)$", "loop_single"),
        (r"^(随机播放|开启随机播放)$", "loop_random"),
        (r"^(顺序播放|列表循环|开启顺序播放)$", "loop_order"),
        (r"^(下一首|切歌|换一首|下一曲|放下一首)$", "next"),
        (r"^(上一首|上一曲|放上一首)$", "prev"),
        (r"^(暂停播放|暂停音乐|暂停一下|暂停)$", "pause"),
        (r"^(继续播放|恢复播放|继续放|继续听)$", "resume"),
        (r"^(停止播放|关闭音乐|停止音乐|关掉音乐|别放了|不要放了)$", "stop"),
    ]
    for pat, ctrl_mode in control_rules:
        if re.search(pat, compact):
            return MusicIntent(action="control", mode=ctrl_mode, raw_text=raw_text)

    if "酷狗" in compact:
        return None

    # 3. 点歌触发语句（支持“放、放个、来个、听个、我想听”等自然口语，同时排除“放假/放心/放学”等非点歌动词）
    play_trigger = re.search(
        r"(?:免费)?(?:播放|放一首|放首|放一曲|放个|放点|放歌|(?<![开停释播摆存堆])放(?!(?:假|心|弃|手|下|大|小|学|晴|凉|水|电|盐|糖|油|进|在|到|回|着|了|吧|吗|弃|松|宽|慢|轻|屁))|来一首|来首|来个|来点|我想听|想听|我要听|给我放|帮我放|听一首|听首|听个|听听|点一首|点歌)\s*(?:一首|首|一个(?!小时|钟头)|个|一点|点)?\s*(.*)$",
        s,
    )
    if not play_trigger:
        return None

    body = play_trigger.group(1).strip()
    body = re.sub(r"[《》\"'“”]+", " ", body)
    body = re.sub(r"\s+", " ", body).strip()
    body = re.sub(r"(吧|呀|哦|喔)+$", "", body).strip()
    if not body or body in ("一首", "首", "一首歌", "歌", "一个", "一曲", "音乐", "歌曲"):
        return MusicIntent(action="play", mode="single", raw_text=raw_text, query="")

    version_pref = ""
    if any(w in body.casefold() for w in ("翻唱", "cover")):
        version_pref = "cover"
    elif any(w in body.casefold() for w in ("原唱", "原版")):
        version_pref = "original"
    elif any(w in body.casefold() for w in ("伴奏", "纯音乐", "钢琴版")):
        version_pref = "instrumental"
    elif any(w in body.casefold() for w in ("dj", "dj版", "慢摇", "remix")):
        version_pref = "dj"
    elif any(w in body.casefold() for w in ("现场", "live")):
        version_pref = "live"

    body_low = body.casefold()

    # (a) 演唱会模式
    if any(k in body_low for k in CONCERT_KEYWORDS):
        artist = _detect_artist_in_text(body)
        kw = f"{body} 完整版" if "完整" not in body else body
        return MusicIntent(
            action="play", mode="concert", raw_text=raw_text,
            query=body, artist=artist, search_keyword=kw, version_pref="live",
        )

    # (b) 串烧模式
    if any(k in body_low for k in ("串烧", "联唱", "连唱", "混音")) or (
        "dj" in body_low and any(w in body_low for w in ("串烧", "合集", "热门", "经典", "老歌", "粤语", "抖音", "舞曲", "慢摇"))
    ) or re.fullmatch(r"(?:dj|DJ)\s*(?:歌曲|音乐|舞曲)?", body):
        artist = _detect_artist_in_text(body)
        cleaned = re.sub(r"^(?:的)+", "", body).strip()
        if artist and cleaned.startswith(artist) and not cleaned[len(artist):].startswith(" "):
            kw = f"{artist} {cleaned[len(artist):].lstrip('的 ')}"
        else:
            kw = cleaned
        return MusicIntent(
            action="play", mode="medley", raw_text=raw_text,
            query=cleaned, artist=artist, search_keyword=kw.strip(), version_pref="dj" if "dj" in body_low else "",
        )

    # (c) 指定时长模式
    dur_sec, dur_span = _parse_duration_seconds(body)
    if dur_sec >= 600:
        rest = body.replace(dur_span, "").lstrip("的 ").strip()
        rest_clean = re.sub(r"(的歌曲|的歌|的音乐)+$", "", rest).strip() or rest
        artist = _detect_artist_in_text(rest_clean)
        kw = f"{rest_clean} {dur_span} 合集" if "合集" not in rest_clean else f"{rest_clean} {dur_span}"
        return MusicIntent(
            action="play", mode="timed_content", raw_text=raw_text,
            query=body, artist=artist, search_keyword=kw, target_duration_sec=dur_sec,
        )

    # (d) 明确提到“合集 / 精选 / 歌单 / 连续播放”
    if any(k in body_low for k in COLLECTION_KEYWORDS):
        artist = _detect_artist_in_text(body)
        if artist:
            kw = body if any(w in body for w in ("合集", "精选", "连续")) else f"{artist} 经典歌曲合集"
            return MusicIntent(
                action="play", mode="artist_collection", raw_text=raw_text,
                query=body, artist=artist, search_keyword=kw,
            )
        kw = body if any(w in body for w in ("合集", "精选", "连续")) else f"{body} 合集"
        return MusicIntent(action="play", mode="theme_playlist", raw_text=raw_text, query=body, search_keyword=kw)

    # (e) 歌手合集模式（“周杰伦的歌”、“周杰伦”）
    m_artist_songs = re.fullmatch(r"(.{1,12}?)(?:的)?(?:歌曲|歌|金曲|老歌|热门歌曲|经典歌)", body)
    if m_artist_songs:
        cand = m_artist_songs.group(1).strip()
        if MEMORY.is_known_artist(cand):
            return MusicIntent(
                action="play", mode="artist_collection", raw_text=raw_text,
                query=f"{cand}的歌", artist=cand, search_keyword=f"{cand} 经典歌曲合集",
            )
    if MEMORY.is_known_artist(body):
        return MusicIntent(
            action="play", mode="artist_collection", raw_text=raw_text,
            query=f"{body}的歌", artist=body, search_keyword=f"{body} 经典歌曲合集",
        )

    # (f) 主题歌单模式
    if any(k in body_low for k in THEME_KEYWORDS) and not re.search(r"(.{2,8})的(.{2,15})", body):
        kw = body if any(w in body for w in ("合集", "精选", "连续")) else f"{body} 合集"
        return MusicIntent(action="play", mode="theme_playlist", raw_text=raw_text, query=body, search_keyword=kw)

    # (g) 精准单曲模式
    artist = ""
    song = body
    m_pair = re.match(r"^(.{1,15}?)\s*的\s*(.+)$", body)
    if m_pair:
        left = re.sub(r"(乐队|组合)$", "", m_pair.group(1).strip()).strip()
        right = m_pair.group(2).strip()
        if right in ("歌", "歌曲", "音乐", "金曲"):
            return MusicIntent(
                action="play", mode="artist_collection", raw_text=raw_text,
                query=f"{left}的歌", artist=left, search_keyword=f"{left} 经典歌曲合集",
            )
        artist = left
        song = right
    else:
        det = _detect_artist_in_text(body)
        if det and body.casefold().startswith(det.casefold()) and len(body) > len(det) + 1:
            artist = det
            song = body[len(det):].lstrip(" -—的").strip()

    song_clean = re.sub(r"(?:原唱|原版|翻唱|完整版|dj版|DJ版|现场版|live版|伴奏|纯音乐)$", "", song, flags=re.IGNORECASE).strip() or song
    kw = f"{artist} {song_clean}".strip() if artist else song_clean
    if version_pref == "cover":
        kw = f"{kw} 翻唱"
    elif version_pref == "dj":
        kw = f"{kw} DJ"
    elif version_pref == "live":
        kw = f"{kw} 现场"

    return MusicIntent(
        action="play", mode="single", raw_text=raw_text,
        query=f"{artist} {song_clean}".strip() if artist else song_clean,
        artist=artist, song=song_clean, search_keyword=kw, version_pref=version_pref,
    )


def extract_song_query(text: str) -> str:
    intent = parse_music_intent(text)
    if intent and intent.action == "play":
        return intent.query
    return ""


def is_utterance_complete(text: str) -> tuple[bool, float]:
    """
    动态语音等待判断：返回 (是否已完整, 建议等待秒数)
    - 明确控制指令 -> 0.0s
    - 完整单曲 -> 0.28s
    - 完整合集/主题/串烧/演唱会/指定时长 -> 0.35s
    - 未说完（如“播放一首”“播放周杰伦的”） -> 1.6s
    """
    s = clean_utterance(text)
    if not s:
        return False, 1.6
    # 以明显未说完的词结尾
    if re.search(r"(的|一首|放一首|播放|来一首|听一首|给我放|帮我放|来点|放点)$", s):
        return False, 1.6
    intent = parse_music_intent(s)
    if not intent:
        return False, 1.6
    if intent.action == "control":
        return True, 0.0
    if not intent.query:
        return False, 1.6
    if intent.mode == "single":
        # 如果只说了一个歌手名或单字，可能后面还在说歌名
        if len(intent.song) <= 1:
            return False, 1.2
        return True, 0.28
    # 歌手合集如果仅说了歌手名（如“播放周杰伦”），给 0.45s 防止用户紧接着补“的晴天”
    if intent.mode == "artist_collection" and not any(w in s for w in ("的歌", "歌曲", "合集", "精选")):
        return True, 0.48
    return True, 0.35


# ==================== HTTP 流式代理（首段预缓冲 0ms 吐出 + 连接复用 + Range 完整支持） ====================
def get_lan_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("192.168.0.1", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "192.168.0.150"


def _prune_streams():
    now = time.time()
    with _STREAM_LOCK:
        for tok, meta in list(_STREAM_REGISTRY.items()):
            if now > meta.get("until", 0):
                _STREAM_REGISTRY.pop(tok, None)
        while len(_STREAM_REGISTRY) > 36:
            _STREAM_REGISTRY.pop(next(iter(_STREAM_REGISTRY)), None)


def close_unused_prebuffers(keep_token: str = ""):
    """兼容保留接口（V3 已移除不稳定的跨线程响应对象复用，不再滞留未消费上游连接）"""
    _prune_streams()


def _enforce_auto_cache_limit():
    """L4 自动缓存容量淘汰（LRU），仅操作 .auto_cache，绝不触碰用户自有音乐目录"""
    try:
        if not os.path.isdir(AUTO_CACHE_DIR):
            return
        files = []
        total = 0
        for fn in os.listdir(AUTO_CACHE_DIR):
            fp = os.path.join(AUTO_CACHE_DIR, fn)
            if os.path.isfile(fp):
                st = os.stat(fp)
                files.append((st.st_atime, st.st_size, fp))
                total += st.st_size
        if total <= MAX_AUTO_CACHE_BYTES:
            return
        files.sort(key=lambda x: x[0])  # 最久未访问优先淘汰
        for _, sz, fp in files:
            if total <= int(MAX_AUTO_CACHE_BYTES * 0.8):
                break
            try:
                os.remove(fp)
                total -= sz
            except Exception:
                pass
    except Exception:
        pass


class _MusicHandler(http.server.SimpleHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def do_HEAD(self):
        if self.path.startswith("/stream/"):
            token = self.path.split("/stream/", 1)[1].split("?", 1)[0]
            with _STREAM_LOCK:
                meta = _STREAM_REGISTRY.get(token)
            if not meta:
                self.send_error(404, "Stream expired")
                return
            self.send_response(200)
            self.send_header("Content-Type", meta.get("mime", "audio/aac"))
            if not meta.get("remux_adts"):
                self.send_header("Accept-Ranges", "bytes")
            self.send_header("Connection", "close")
            self.end_headers()
            return
        self._serve_local_file(head_only=True)

    def do_GET(self):
        if self.path.startswith("/_local_cmd"):
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                self.send_error(403, "Forbidden")
                return
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            text = (qs.get("text") or [""])[0]
            action = (qs.get("action") or ["cmd"])[0]
            if not _LOCAL_CMD_HANDLER:
                self.send_error(503, "Handler not ready")
                return
            try:
                res = _LOCAL_CMD_HANDLER(action, text)
                body = json.dumps(res, ensure_ascii=False).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)
            except Exception as e:
                body = json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False).encode("utf-8")
                self.send_response(500)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)
            return

        if self.path.startswith("/stream/"):
            token = self.path.split("/stream/", 1)[1].split("?", 1)[0]
            with _STREAM_LOCK:
                meta = _STREAM_REGISTRY.get(token)
            if not meta:
                self.send_error(404, "Stream expired")
                return
            self._serve_proxy_stream(meta)
            return

        self._serve_local_file(head_only=False)

    def _serve_local_file(self, head_only: bool = False):
        """完整支持 HTTP 200/206/416、HEAD、Range、Content-Range 的本地音频文件服务，并关联性能追踪"""
        rel = urllib.parse.unquote(self.path.split("?", 1)[0]).lstrip("/")
        fpath = os.path.normpath(os.path.join(MUSIC_DIR, rel))
        if not fpath.startswith(os.path.normpath(MUSIC_DIR)) or not os.path.isfile(fpath):
            self.send_error(404, "File not found")
            return

        fsize = os.path.getsize(fpath)
        ext = os.path.splitext(fpath)[1].lower()
        mime_map = {".aac": "audio/aac", ".m4a": "audio/mp4", ".mp3": "audio/mpeg", ".wav": "audio/wav", ".flac": "audio/flac", ".ogg": "audio/ogg"}
        mime = mime_map.get(ext, "application/octet-stream")

        # 查找是否关联当前活跃的本地缓存 trace
        trace: Optional[PerfTrace] = None
        for tr in list(_ACTIVE_TRACES.values())[-5:]:
            if tr.stream_mode == "local_file" and tr.token == rel:
                trace = tr
                break
        if trace and not head_only:
            trace.http_req_count += 1
            if trace.t_speaker_req is None:
                trace.t_speaker_req = time.monotonic()
                trace.state = "SPEAKER_REQUESTED"

        rng = (self.headers.get("Range") or "").strip()
        start, end = 0, fsize - 1
        status = 200
        if rng.startswith("bytes="):
            spec = rng[6:].split(",", 1)[0].strip()
            parts = spec.split("-", 1)
            try:
                if parts[0] == "" and parts[1]:
                    suffix = int(parts[1])
                    start = max(0, fsize - suffix)
                    end = fsize - 1
                else:
                    start = int(parts[0]) if parts[0] else 0
                    end = int(parts[1]) if parts[1] else fsize - 1
                if start >= fsize or start > end or start < 0:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{fsize}")
                    self.send_header("Connection", "close")
                    self.end_headers()
                    return
                end = min(end, fsize - 1)
                status = 206
            except ValueError:
                start, end, status = 0, fsize - 1, 200

        length = end - start + 1
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(length))
        if status == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{fsize}")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Connection", "close")
        self.end_headers()
        if head_only:
            return

        try:
            with open(fpath, "rb") as fp:
                fp.seek(start)
                rem = length
                while rem > 0:
                    ch = fp.read(min(32768, rem))
                    if not ch:
                        break
                    self.wfile.write(ch)
                    rem -= len(ch)
                    if trace:
                        if trace.t_proxy_first_byte is None:
                            trace.t_proxy_first_byte = time.monotonic()
                            trace.state = "PROXY_FIRST_BYTE"
                        trace.bytes_sent += len(ch)
                        if trace.t_playback_progressing is None and trace.bytes_sent >= 131072:
                            trace.t_playback_progressing = time.monotonic()
                            trace.state = "PLAYBACK_PROGRESSING"
                            print(f"🎶 [PLAYBACK_PROGRESSING] {trace.format_log()}", flush=True)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

    def _serve_proxy_stream(self, meta: dict):
        req_range = (self.headers.get("Range") or "").strip()
        trace: Optional[PerfTrace] = meta.get("trace")
        if trace:
            trace.http_req_count += 1
            if trace.t_speaker_req is None:
                trace.t_speaker_req = time.monotonic()
                trace.state = "SPEAKER_REQUESTED"

        # 优先方案：对 B 站 DASH fMP4 采用零转码 ADTS 实时解封装，彻底根除 LX06 200KB Range 扫描风暴！
        if meta.get("remux_adts") and FFMPEG_BIN:
            self._serve_adts_remux_stream(meta, trace)
            return

        # 标准连接池流式代理（不跨线程复用响应对象，完整支持 Range/206/备用节点容错）
        urls_to_try = [meta["url"]] + list(meta.get("backup_urls") or [])
        headers = dict(meta.get("headers") or {})
        if req_range:
            headers["Range"] = req_range
        else:
            headers["Range"] = "bytes=0-"

        save_path = meta.get("save_path")
        is_from_zero = (not req_range) or req_range == "bytes=0-"
        allow_disk_cache = bool(meta.get("allow_disk_cache", False))
        should_cache = bool(allow_disk_cache and save_path and is_from_zero and not os.path.exists(save_path))
        tmp_path = (save_path + "." + uuid.uuid4().hex + ".part") if should_cache else None

        for remote_url in urls_to_try:
            resp = None
            try:
                resp = _CDN_SESSION.get(remote_url, headers=headers, stream=True, timeout=(4.5, 12.0))
                if resp.status_code not in (200, 206):
                    resp.close()
                    continue
                self._stream_from_upstream(
                    resp, resp.iter_content(chunk_size=32768), resp.status_code, dict(resp.headers),
                    meta, tmp_path, save_path, trace,
                )
                return
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
                return
            except Exception:
                if resp is not None:
                    try:
                        resp.close()
                    except Exception:
                        pass
                continue
        if trace:
            trace.state = "PLAYBACK_FAILED"
        try:
            self.send_error(502, "Upstream audio unavailable")
        except Exception:
            pass

    def _serve_adts_remux_stream(self, meta: dict, trace: Optional[PerfTrace]):
        """零转码实时拆包：B站 DASH fMP4 -> 标准 ADTS AAC 流（1次连接、秒出声、单曲同步落盘 L4 .aac 缓存）"""
        urls_to_try = [meta["url"]] + list(meta.get("backup_urls") or [])
        headers = dict(meta.get("headers") or {})
        headers["Range"] = "bytes=0-"

        # 0. 高效低延迟 CDN 建连 + FFmpeg 低延迟零转码 ADTS 拆包（首包 4KB 立即 flush）
        t_cdn0 = time.monotonic()
        resp = None
        for remote_url in urls_to_try:
            try:
                r = _CDN_SESSION.get(remote_url, headers=headers, stream=True, timeout=(4.5, 12.0))
                if r.status_code in (200, 206):
                    resp = r
                    if trace:
                        trace.cdn_hdr_ms = (time.monotonic() - t_cdn0) * 1000.0
                    break
                r.close()
            except Exception:
                continue

        if resp is None:
            if trace:
                trace.state = "PLAYBACK_FAILED"
            try:
                self.send_error(502, "Upstream CDN unavailable")
            except Exception:
                pass
            return

        save_path = meta.get("save_path")
        allow_disk_cache = bool(meta.get("allow_disk_cache", False))
        try:
            clen = int(resp.headers.get("Content-Length", "0"))
            if clen > MAX_CACHE_FILE_BYTES:
                allow_disk_cache = False
        except ValueError:
            pass
        should_cache = bool(allow_disk_cache and save_path and not os.path.exists(save_path))
        tmp_path = (save_path + "." + uuid.uuid4().hex + ".part") if should_cache else None

        proc = None
        fp = None
        written = 0
        upstream_done = threading.Event()
        upstream_ok = {"done": False}
        try:
            t_ff0 = time.monotonic()
            proc = subprocess.Popen(
                [
                    FFMPEG_BIN, "-loglevel", "error",
                    "-probesize", "32768", "-analyzeduration", "0",
                    "-fflags", "nobuffer", "-flags", "low_delay",
                    "-i", "pipe:0", "-vn", "-c:a", "copy", "-f", "adts", "pipe:1",
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
            )

            def _feeder():
                try:
                    for ch in resp.iter_content(chunk_size=16384):
                        if not ch:
                            continue
                        if trace and trace.t_upstream_first_byte is None:
                            trace.t_upstream_first_byte = time.monotonic()
                        proc.stdin.write(ch)
                    upstream_ok["done"] = True
                except Exception:
                    pass
                finally:
                    try:
                        proc.stdin.close()
                    except Exception:
                        pass
                    try:
                        resp.close()
                    except Exception:
                        pass
                    upstream_done.set()

            threading.Thread(target=_feeder, daemon=True).start()

            # 首包 4KB 有效 ADTS 帧即刻发 HTTP 200 头并 flush，大幅缩短首包等待！
            first_out = proc.stdout.read(4096)
            if not first_out:
                if trace:
                    trace.state = "PLAYBACK_FAILED"
                self.send_error(502, "Empty remuxed audio")
                return
            if trace:
                trace.first_adts_ms = (time.monotonic() - t_ff0) * 1000.0

            self.send_response(200)
            self.send_header("Content-Type", "audio/aac")
            self.send_header("Connection", "close")
            self.end_headers()

            if tmp_path:
                os.makedirs(os.path.dirname(tmp_path), exist_ok=True)
                fp = open(tmp_path, "wb")

            chunk = first_out
            first_flushed = False
            while chunk:
                self.wfile.write(chunk)
                if not first_flushed:
                    self.wfile.flush()
                    first_flushed = True
                written += len(chunk)
                if trace:
                    if trace.t_proxy_first_byte is None:
                        trace.t_proxy_first_byte = time.monotonic()
                        trace.state = "PROXY_FIRST_BYTE"
                    trace.bytes_sent += len(chunk)
                    if trace.t_playback_progressing is None and trace.bytes_sent >= 131072:
                        trace.t_playback_progressing = time.monotonic()
                        trace.state = "PLAYBACK_PROGRESSING"
                        print(f"🎶 [PLAYBACK_PROGRESSING] {trace.format_log()}", flush=True)
                if fp:
                    if written <= MAX_CACHE_FILE_BYTES:
                        fp.write(chunk)
                    else:
                        fp.close()
                        fp = None
                        try:
                            os.remove(tmp_path)
                        except Exception:
                            pass
                        tmp_path = None
                chunk = proc.stdout.read(16384)

            if fp:
                fp.close()
                fp = None
            upstream_done.wait(timeout=1.0)
            if tmp_path and os.path.exists(tmp_path):
                if upstream_ok["done"] and written > 100 * 1024 and save_path:
                    try:
                        os.replace(tmp_path, save_path)
                        threading.Thread(target=_enforce_auto_cache_limit, daemon=True).start()
                        print(f"💾 已缓存标准 AAC 单曲到 L4: {os.path.basename(save_path)} ({written / 1024 / 1024:.1f} MB)", flush=True)
                    except Exception:
                        pass
                else:
                    try:
                        os.remove(tmp_path)
                    except Exception:
                        pass
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        except Exception as e:
            print(f"⚠️ ADTS 流式解封装异常: {type(e).__name__}", flush=True)
        finally:
            if fp:
                try:
                    fp.close()
                except Exception:
                    pass
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except Exception:
                    pass
            if proc is not None:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                resp.close()
            except Exception:
                pass

    def _stream_from_upstream(
        self, resp, chunk_iter, status_code: int, up_headers: dict,
        meta: dict, tmp_path: Optional[str], save_path: Optional[str], trace: Optional[PerfTrace],
    ):
        try:
            try:
                clen = int(up_headers.get("Content-Length", "0"))
                if clen > MAX_CACHE_FILE_BYTES:
                    tmp_path = None
            except ValueError:
                pass

            out_status = status_code
            if not self.headers.get("Range") and status_code == 206:
                out_status = 200
            self.send_response(out_status)
            self.send_header("Content-Type", up_headers.get("Content-Type", meta.get("mime", "audio/mp4")))
            if "Content-Length" in up_headers:
                self.send_header("Content-Length", up_headers["Content-Length"])
            if out_status == 206 and "Content-Range" in up_headers:
                self.send_header("Content-Range", up_headers["Content-Range"])
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Connection", "close")
            self.end_headers()

            if tmp_path:
                os.makedirs(os.path.dirname(tmp_path), exist_ok=True)
            fp = open(tmp_path, "wb") if tmp_path else None
            written = 0
            completed = False
            try:
                for chunk in chunk_iter:
                    if not chunk:
                        continue
                    if trace and trace.t_upstream_first_byte is None:
                        trace.t_upstream_first_byte = time.monotonic()
                    self.wfile.write(chunk)
                    if trace:
                        if trace.t_proxy_first_byte is None:
                            trace.t_proxy_first_byte = time.monotonic()
                            trace.state = "PROXY_FIRST_BYTE"
                        trace.bytes_sent += len(chunk)
                        if trace.t_playback_progressing is None and trace.bytes_sent >= 131072:
                            trace.t_playback_progressing = time.monotonic()
                            trace.state = "PLAYBACK_PROGRESSING"
                            print(f"🎶 [PLAYBACK_PROGRESSING] {trace.format_log()}", flush=True)
                    written += len(chunk)
                    if fp:
                        if written <= MAX_CACHE_FILE_BYTES:
                            fp.write(chunk)
                        else:
                            fp.close()
                            fp = None
                            try:
                                os.remove(tmp_path)
                            except Exception:
                                pass
                            tmp_path = None

                full_range = up_headers.get("Content-Range") == f"bytes 0-{written - 1}/{written}"
                completed = written > 100 * 1024 and (status_code == 200 or (status_code == 206 and full_range))
            finally:
                if fp:
                    fp.close()
                if tmp_path and os.path.exists(tmp_path):
                    if completed and save_path:
                        try:
                            os.replace(tmp_path, save_path)
                            threading.Thread(target=_enforce_auto_cache_limit, daemon=True).start()
                            print(f"💾 已缓存单曲到 L4 自动缓存: {os.path.basename(save_path)} ({written / 1024 / 1024:.1f} MB)", flush=True)
                        except Exception:
                            pass
                    else:
                        try:
                            os.remove(tmp_path)
                        except Exception:
                            pass
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        except Exception as e:
            print(f"⚠️ 流式转发异常: {type(e).__name__}", flush=True)
        finally:
            try:
                resp.close()
            except Exception:
                pass


class _ThreadingTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


def clear_temp_cache(reason: str = "shutdown"):
    """仅清理未完成的 .part 临时文件，绝不删除用户自有音乐与有效 L4 缓存"""
    removed = 0
    for d in (MUSIC_DIR, AUTO_CACHE_DIR):
        if not os.path.isdir(d):
            continue
        for fn in os.listdir(d):
            if fn.endswith(".part"):
                try:
                    os.remove(os.path.join(d, fn))
                    removed += 1
                except Exception:
                    pass
    if removed:
        print(f"🧹 已清理 {removed} 个未完成临时分片 ({reason})", flush=True)


_cleanup_registered = False
_WIN_HANDLER_REF = None


def _register_cleanup_hooks():
    global _cleanup_registered
    if _cleanup_registered:
        return
    _cleanup_registered = True
    atexit.register(clear_temp_cache, "atexit")
    atexit.register(close_unused_prebuffers)
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                prev = signal.getsignal(sig)
                def _on_sig(signum, frame, _prev=prev):
                    close_unused_prebuffers()
                    clear_temp_cache(f"signal_{signum}")
                    if callable(_prev):
                        _prev(signum, frame)
                    raise SystemExit(0)
                signal.signal(sig, _on_sig)
            except Exception:
                pass
    if os.name == "nt":
        try:
            import ctypes
            HandlerRoutine = ctypes.WINFUNCTYPE(ctypes.c_bool, ctypes.c_ulong)
            def _win_ctrl_handler(ctrl_type):
                if ctrl_type in (0, 2, 5, 6):
                    close_unused_prebuffers()
                    clear_temp_cache(f"win_ctrl_{ctrl_type}")
                return False
            global _WIN_HANDLER_REF
            _WIN_HANDLER_REF = HandlerRoutine(_win_ctrl_handler)
            ctypes.windll.kernel32.SetConsoleCtrlHandler(_WIN_HANDLER_REF, True)
        except Exception:
            pass


def start_music_http_server():
    global _http_started
    if _http_started:
        return
    os.makedirs(MUSIC_DIR, exist_ok=True)
    os.makedirs(AUTO_CACHE_DIR, exist_ok=True)
    clear_temp_cache("startup_reset")
    _register_cleanup_hooks()
    handler = functools.partial(_MusicHandler, directory=MUSIC_DIR)
    server = _ThreadingTCPServer(("0.0.0.0", MUSIC_HTTP_PORT), handler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    _http_started = True
    threading.Thread(target=_bili_warmup, daemon=True).start()
    print(f"🎵 高性能音乐流式代理(预缓冲复用+四级缓存)已启动: http://{get_lan_ip()}:{MUSIC_HTTP_PORT}", flush=True)


def find_local_song(query: str, mode: str = "single", version_pref: str = "") -> Optional[tuple[str, str]]:
    """
    L4 本地单曲检索：优先用户自有目录 MUSIC_DIR，其次自动缓存 AUTO_CACHE_DIR。
    返回 (相对 URL 路径, 歌曲展示名) 或 None。仅单曲模式且非翻唱/DJ 允许命中。
    """
    if mode != "single" or version_pref not in ("", "original") or not query:
        return None
    tokens = [t.lower() for t in re.split(r"[\s的\-_]+", query) if t.strip()]
    if not tokens:
        return None

    search_dirs = [
        (MUSIC_DIR, ""),
        (AUTO_CACHE_DIR, ".auto_cache/"),
    ]
    best = None
    best_score = 0
    for d, url_prefix in search_dirs:
        if not os.path.isdir(d):
            continue
        for fn in os.listdir(d):
            if not fn.lower().endswith(AUDIO_EXTS):
                continue
            fpath = os.path.join(d, fn)
            if not os.path.isfile(fpath) or os.path.getsize(fpath) < 100 * 1024:
                continue
            low = fn.lower()
            score = sum(1 for t in tokens if t in low)
            if score == len(tokens) and score > best_score:
                best_score = score
                best = (url_prefix + urllib.parse.quote(fn), os.path.splitext(fn)[0])
    return best


# ==================== B站无全局阻塞连接池、失败缓存与 2 路并行解析 ====================
def _make_pooled_session(headers: dict) -> requests.Session:
    s = requests.Session()
    adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16, max_retries=0)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.headers.update(headers)
    return s


_BASE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Referer": "https://www.bilibili.com/",
}
_BILI = _make_pooled_session(_BASE_HEADERS)
_CDN_SESSION = _make_pooled_session(_BASE_HEADERS)
_COOKIE_LOCK = threading.Lock()
_COOKIE_READY = False


def _bili_ensure_cookies(force_refresh: bool = False):
    global _COOKIE_READY
    if _COOKIE_READY and _BILI.cookies and not force_refresh:
        return
    with _COOKIE_LOCK:
        if _COOKIE_READY and _BILI.cookies and not force_refresh:
            return
        try:
            with _BILI.get("https://www.bilibili.com/", stream=True, timeout=3.0) as r:
                r.raise_for_status()
            _COOKIE_READY = True
        except Exception:
            pass


def _bili_warmup():
    _bili_ensure_cookies(force_refresh=True)


def _is_bvid_failed(bvid: str) -> bool:
    with _FAILED_LOCK:
        rec = _FAILED_BVIDS.get(bvid)
        if not rec:
            return False
        if time.time() < rec[0]:
            return True
        _FAILED_BVIDS.pop(bvid, None)
        return False


def _mark_bvid_failed(bvid: str, reason: str, ttl_sec: float = 1800.0):
    with _FAILED_LOCK:
        _FAILED_BVIDS[bvid] = (time.time() + ttl_sec, reason)
        if len(_FAILED_BVIDS) > 300:
            _FAILED_BVIDS.pop(next(iter(_FAILED_BVIDS)), None)


def _record_source_stat(src_key: str, ok: bool, elapsed_ms: float = 0.0, rate_limited: bool = False):
    with _STATS_LOCK:
        st = _SOURCE_STATS[src_key]
        if ok:
            st["ok"] += 1
            st["avg_ms"] = st["avg_ms"] * 0.7 + elapsed_ms * 0.3
            st["backoff_until"] = 0.0
        else:
            st["fail"] += 1
            if rate_limited:
                st["backoff_until"] = time.time() + 15.0


def _parse_bili_duration(dur_str: str) -> int:
    if not dur_str:
        return 0
    parts = dur_str.strip().split(":")
    try:
        nums = [int(p) for p in parts]
        if len(nums) == 2:
            return nums[0] * 60 + nums[1]
        if len(nums) == 3:
            return nums[0] * 3600 + nums[1] * 60 + nums[2]
    except ValueError:
        pass
    return 0


def _extract_core_terms(text: str) -> list[str]:
    low = (text or "").casefold()
    terms: list[str] = []
    for k in (
        "90年代", "80年代", "70年代", "00年代", "粤语", "闽南语", "英文", "欧美", "日文",
        "抖音", "老歌", "金曲", "经典", "怀旧", "热门", "开车", "车载", "睡眠", "助眠",
        "轻音乐", "纯音乐", "钢琴", "古筝", "儿童", "儿歌", "宝宝", "摇篮曲", "伤感",
        "治愈", "励志", "运动", "健身", "民谣", "摇滚", "说唱", "古风", "国风", "广场舞",
        "串烧", "联唱", "混音", "dj", "慢摇",
    ):
        if k in low:
            terms.append(k)
    if "儿童" in terms and "儿歌" not in terms:
        terms.append("儿歌")
    if "轻音乐" in terms and "纯音乐" not in terms:
        terms.append("纯音乐")
    if not terms:
        terms = [t for t in re.split(r"[\s的]+", low) if t and t not in ("合集", "完整版", "歌曲", "音乐")]
    return terms


def _score_bili_candidates(results: list[dict], intent: MusicIntent) -> list[dict]:
    scored: list[dict] = []
    mode = intent.mode
    artist_low = intent.artist.casefold()
    song_low = intent.song.casefold()
    kw_terms = _extract_core_terms(intent.search_keyword)

    for item in results:
        bvid = item.get("bvid")
        if not bvid or _is_bvid_failed(bvid):
            continue
        raw_title = re.sub("<[^>]+>", "", item.get("title", "")).strip()
        title_low = raw_title.casefold()
        author_low = (item.get("author") or "").casefold()
        dur = _parse_bili_duration(item.get("duration") or "")
        play_cnt = int(item.get("play") or 0) if str(item.get("play") or "").isdigit() else 0
        score = 0.0

        if mode == "single":
            if dur < 45 or dur > 600:
                continue
            if song_low and song_low not in title_low:
                continue
            if artist_low and (artist_low not in title_low and artist_low not in author_low):
                continue
            bad_words = list(NON_ORIGINAL_WORDS)
            if intent.version_pref == "cover":
                bad_words = [w for w in bad_words if w not in ("翻唱", "cover")]
            elif intent.version_pref == "live":
                bad_words = [w for w in bad_words if w not in ("现场", "live")]
            elif intent.version_pref == "dj":
                bad_words = [w for w in bad_words if w not in ("dj", "remix", "慢摇")]
            elif intent.version_pref == "instrumental":
                bad_words = [w for w in bad_words if w not in ("纯音乐", "钢琴", "伴奏")]
            if any(w in title_low and w not in intent.raw_text.casefold() for w in bad_words):
                continue

            score += 40.0
            if artist_low and artist_low in title_low:
                score += 20.0
            if 120 <= dur <= 360:
                score += 22.0
            elif 90 <= dur <= 450:
                score += 10.0
            if any(w in title_low for w in ("原唱", "官方", "mv", "完整版")):
                score += 10.0
            if intent.version_pref == "cover" and ("翻唱" in title_low or "cover" in title_low):
                score += 25.0
            elif intent.version_pref == "dj" and ("dj" in title_low or "remix" in title_low):
                score += 25.0
            elif intent.version_pref == "live" and ("现场" in title_low or "live" in title_low):
                score += 25.0

        elif mode == "artist_collection":
            if artist_low and artist_low not in title_low:
                continue
            if any(w in title_low for w in IRRELEVANT_COLLECTION_WORDS) or any(w in title_low for w in ("单曲循环", "循环*", "作曲")):
                continue
            is_named_col = any(w in title_low for w in ("合集", "精选", "连续", "全集", "歌单", "首", "金曲", "串烧"))
            if dur < 600 and not is_named_col:
                continue
            if dur < 180:
                continue
            score += 30.0 + (20.0 if is_named_col else 0.0)
            if 1800 <= dur <= 10800:
                score += 30.0
            elif 900 <= dur < 1800:
                score += 18.0
            elif dur > 10800:
                score += 10.0
            else:
                score += 6.0

        elif mode == "medley":
            if artist_low and artist_low not in title_low:
                continue
            if any(w in title_low for w in IRRELEVANT_COLLECTION_WORDS):
                continue
            if dur < 180:
                continue
            score += 30.0 if any(w in title_low for w in MEDLEY_KEYWORDS) else 5.0
            non_medley_terms = [t for t in kw_terms if t not in MEDLEY_KEYWORDS]
            matched_style = sum(1 for t in non_medley_terms if t in title_low)
            if non_medley_terms and matched_style == 0:
                score -= 25.0
            else:
                score += matched_style * 20.0
            if 300 <= dur <= 7200:
                score += 20.0

        elif mode == "theme_playlist":
            if any(w in title_low for w in IRRELEVANT_COLLECTION_WORDS):
                continue
            if dur < 300:
                continue
            matched_terms = sum(1 for t in kw_terms if t in title_low)
            if kw_terms and matched_terms == 0:
                continue
            score += matched_terms * 18.0
            if any(w in title_low for w in ("合集", "精选", "连续", "歌单", "金曲", "老歌", "纯享", "首")):
                score += 18.0
            if 1200 <= dur <= 10800:
                score += 25.0
            elif 600 <= dur < 1200:
                score += 14.0
            if "vcd" in title_low or "目录" in title_low:
                score -= 25.0

        elif mode == "concert":
            if artist_low and artist_low not in title_low:
                continue
            if any(w in title_low for w in ("解说", "反应", "reaction", "vlog", "抢票", "攻略")):
                continue
            if dur < 1200:
                continue
            score += 30.0
            if "演唱会" in title_low:
                score += 25.0
            if "完整" in title_low or "全场" in title_low:
                score += 15.0
            if 2400 <= dur <= 18000:
                score += 25.0

        elif mode == "timed_content":
            if any(w in title_low for w in IRRELEVANT_COLLECTION_WORDS):
                continue
            target = intent.target_duration_sec
            if dur < max(300, int(target * 0.35)):
                continue
            score += sum(1 for t in kw_terms if t in title_low) * 16.0
            ratio = abs(dur - target) / max(target, 1)
            score += 35.0 if ratio <= 0.25 else (20.0 if ratio <= 0.5 else 8.0)

        if play_cnt > 0:
            score += min(15.0, math.log10(play_cnt + 10) * 2.5)
        score -= MEMORY.recent_play_penalty(bvid)

        scored.append({
            "bvid": bvid,
            "aid": item.get("aid"),
            "title": raw_title,
            "duration": dur,
            "play": play_cnt,
            "score": round(score, 2),
        })

    scored.sort(key=lambda x: x["score"], reverse=True)
    return scored


def _extract_chapters_from_view(view_data: dict) -> list[dict]:
    desc = view_data.get("desc") or ""
    chapters = []
    seen_ts = set()
    for line in desc.splitlines():
        m = re.search(r"(?:^|\s)(\d{1,2}):(\d{2})(?::(\d{2}))?\s*[-—–·、.\s]*(.{1,40})", line.strip())
        if not m:
            continue
        sec = (int(m.group(1)) * 3600 + int(m.group(2)) * 60 + int(m.group(3))) if m.group(3) else (int(m.group(1)) * 60 + int(m.group(2)))
        title = m.group(4).strip()
        if sec not in seen_ts and title:
            seen_ts.add(sec)
            chapters.append({"time_sec": sec, "title": title})
    chapters.sort(key=lambda x: x["time_sec"])
    return chapters if len(chapters) >= 3 else []


def _bili_search_raw(keyword: str) -> list[dict]:
    _bili_ensure_cookies()
    kw = re.sub(r"^(.{2,8}?)的(?=.)", r"\1 ", keyword).strip()
    with _BILI.get(
        "https://api.bilibili.com/x/web-interface/search/type",
        params={"search_type": "video", "keyword": kw, "page_size": 20},
        timeout=4.5,
    ) as resp:
        if resp.status_code == 412:
            _record_source_stat("bili", False, rate_limited=True)
            _bili_ensure_cookies(force_refresh=True)
            return []
        resp.raise_for_status()
        body = resp.json()
        code = body.get("code")
        if code == -412:
            _record_source_stat("bili", False, rate_limited=True)
            _bili_ensure_cookies(force_refresh=True)
            return []
        if code != 0:
            return []
        return (body.get("data") or {}).get("result") or []


def _bili_search_candidates(intent: MusicIntent, trace: Optional[PerfTrace] = None) -> tuple[list[dict], float, bool]:
    """L2 搜索结果缓存 + in-flight 合并（防预检索与正式检索发重复请求），返回 (candidates, search_time, from_cache)"""
    cache_key = intent.cache_key()
    with _SEARCH_LOCK:
        cached = _SEARCH_CACHE.get(cache_key)
        if cached and cached["until"] > time.time():
            items = [c for c in cached["items"] if not _is_bvid_failed(c["bvid"])]
            for it in items:
                it["eff_score"] = it["score"] - MEMORY.recent_play_penalty(it["bvid"])
            items.sort(key=lambda x: x["eff_score"], reverse=True)
            return items, 0.0, True
        inflight = _SEARCH_INFLIGHT.get(cache_key)
        if inflight is None:
            fut: concurrent.futures.Future = concurrent.futures.Future()
            _SEARCH_INFLIGHT[cache_key] = fut
            is_owner = True
        else:
            fut = inflight
            is_owner = False

    if not is_owner:
        t0 = time.monotonic()
        try:
            items = fut.result(timeout=5.0)
            return list(items), time.monotonic() - t0, True
        except Exception:
            return [], time.monotonic() - t0, False

    t0 = time.monotonic()
    scored: list[dict] = []
    try:
        raw_list = _bili_search_raw(intent.search_keyword)
        scored = _score_bili_candidates(raw_list, intent)
        # 若 theme_playlist 带“合集”未命中，尝试去掉“合集”兜底搜一次（提升“粤语经典老歌”等 B 站命中率）
        if not scored and intent.mode == "theme_playlist" and intent.search_keyword.endswith("合集"):
            alt_kw = intent.search_keyword[:-2].strip()
            if alt_kw:
                raw_alt = _bili_search_raw(alt_kw)
                scored = _score_bili_candidates(raw_alt, intent)
        with _SEARCH_LOCK:
            _SEARCH_CACHE[cache_key] = {"until": time.time() + _SEARCH_CACHE_TTL, "items": scored}
            if len(_SEARCH_CACHE) > 80:
                _SEARCH_CACHE.pop(next(iter(_SEARCH_CACHE)), None)
        fut.set_result(scored)
    except Exception as exc:
        print(f"B站检索异常 {type(exc).__name__}", flush=True)
        fut.set_result([])
    finally:
        with _SEARCH_LOCK:
            _SEARCH_INFLIGHT.pop(cache_key, None)

    elapsed = time.monotonic() - t0
    if trace:
        trace.bili_search_ms = (trace.bili_search_ms or 0.0) + elapsed * 1000.0
        trace.t_search_completed = time.monotonic()
        trace.state = "SEARCH_COMPLETED"
    return scored, elapsed, False


def _register_stream_token(
    urls: list[str],
    headers: dict,
    allow_disk_cache: bool,
    save_path: Optional[str],
    meta_extra: dict,
    remux_adts: bool = False,
    ext: str = "aac",
    mime: str = "audio/aac",
    trace: Optional[PerfTrace] = None,
) -> str:
    """
    注册本地流式代理 token（方案 C + 零转码 ADTS 实时解封装）：
    - 不跨线程复用正在读取的 HTTP 响应对象，彻底杜绝连接失效/竞争
    - B 站 DASH fMP4 走 ADTS 零转码解封装（.aac），彻底消除 LX06 200KB Range 扫描风暴
    """
    token = f"{uuid.uuid4().hex[:12]}.{ext}"
    _prune_streams()
    meta = {
        "until": time.time() + STREAM_IDLE_TTL,
        "url": urls[0],
        "backup_urls": urls[1:4],
        "headers": headers,
        "mime": mime,
        "remux_adts": remux_adts,
        "save_path": save_path if allow_disk_cache else None,
        "allow_disk_cache": allow_disk_cache,
        "trace": trace,
        **meta_extra,
    }
    with _STREAM_LOCK:
        _STREAM_REGISTRY[token] = meta
    if trace:
        trace.token = token
        trace.stream_mode = "adts_remux" if (remux_adts and FFMPEG_BIN) else "direct_stream"
        trace.t_url_ready = time.monotonic()
        trace.state = "URL_READY"
    return token


def _bili_resolve_bvid(
    bvid: str,
    intent: MusicIntent,
    part_index: int = 0,
    known_cid: int = 0,
    known_title: str = "",
    known_duration: int = 0,
    trace: Optional[PerfTrace] = None,
    cancel_evt: Optional[threading.Event] = None,
) -> tuple[Optional[PlayResult], list[dict]]:
    """
    无全局锁解析指定 bvid：
    - 若传入 known_cid（来自 L3 索引）且为单曲模式，直接跳过 /view 视频详情请求！
    - 精准区分 -404（记入 30 分钟失败缓存）与 412/403（风控退避）。
    - 直接建立预缓冲 128KB 活跃流供音箱 0ms 首包复用。
    """
    if _is_bvid_failed(bvid) or (cancel_evt and cancel_evt.is_set()):
        return None, []
    t_all = time.monotonic()
    _bili_ensure_cookies()

    queue_items: list[dict] = []
    chapters: list[dict] = []

    try:
        # 1. L3 索引直通：单曲已知 cid 时跳过 /x/web-interface/view，立省 1 次往返！
        if known_cid and intent.mode == "single":
            queue_items = [{
                "bvid": bvid,
                "cid": known_cid,
                "title": known_title or intent.query,
                "duration": known_duration,
                "part_index": 0,
            }]
        else:
            idx_rec = MEDIA_INDEX.get_by_bvid(bvid)
            if idx_rec and idx_rec.get("cid") and (intent.mode == "single" or idx_rec.get("queue_items")):
                if intent.mode != "single" and idx_rec.get("queue_items"):
                    queue_items = list(idx_rec["queue_items"])
                else:
                    queue_items = [{
                        "bvid": bvid,
                        "cid": idx_rec["cid"],
                        "title": idx_rec.get("title", ""),
                        "duration": int(idx_rec.get("duration") or 0),
                        "part_index": 0,
                    }]
                chapters = list(idx_rec.get("chapters") or [])
            elif intent.mode == "single":
                # 单曲模式优先走超轻量 /x/player/pagelist（~200字节），比 /view 快约 40%
                t_view = time.monotonic()
                with _BILI.get("https://api.bilibili.com/x/player/pagelist", params={"bvid": bvid}, timeout=3.5) as r_pl:
                    if r_pl.status_code == 412:
                        _record_source_stat("bili", False, rate_limited=True)
                        return None, []
                    r_pl.raise_for_status()
                    plj = r_pl.json()
                    plcode = plj.get("code")
                    if plcode == -404:
                        _mark_bvid_failed(bvid, "pagelist_-404", ttl_sec=1800.0)
                        MEDIA_INDEX.invalidate_bvid(bvid)
                        return None, []
                    if plcode != 0 or not plj.get("data"):
                        _mark_bvid_failed(bvid, f"pagelist_{plcode}", ttl_sec=300.0)
                        return None, []
                    p0 = plj["data"][0]
                if trace and trace.bili_view_ms is None:
                    trace.bili_view_ms = (time.monotonic() - t_view) * 1000.0
                queue_items = [{
                    "bvid": bvid,
                    "cid": p0["cid"],
                    "title": known_title or p0.get("part") or intent.query,
                    "duration": known_duration or int(p0.get("duration") or 0),
                    "part_index": 0,
                }]
            else:
                t_view = time.monotonic()
                with _BILI.get("https://api.bilibili.com/x/web-interface/view", params={"bvid": bvid}, timeout=4.0) as r_view:
                    if r_view.status_code == 412:
                        _record_source_stat("bili", False, rate_limited=True)
                        return None, []
                    r_view.raise_for_status()
                    vj = r_view.json()
                    vcode = vj.get("code")
                    if vcode == -404:
                        _mark_bvid_failed(bvid, "view_-404", ttl_sec=1800.0)
                        MEDIA_INDEX.invalidate_bvid(bvid)
                        return None, []
                    if vcode == -412:
                        _record_source_stat("bili", False, rate_limited=True)
                        return None, []
                    if vcode != 0:
                        _mark_bvid_failed(bvid, f"view_{vcode}", ttl_sec=300.0)
                        return None, []
                    vdata = vj["data"]
                if trace:
                    trace.bili_view_ms = (trace.bili_view_ms or 0.0) + (time.monotonic() - t_view) * 1000.0

                pages = vdata.get("pages") or []
                ugc_season = vdata.get("ugc_season") or {}
                if intent.mode != "single":
                    if len(pages) > 1:
                        for idx, p in enumerate(pages):
                            queue_items.append({
                                "bvid": bvid,
                                "cid": p["cid"],
                                "title": f"{vdata.get('title', '')} - P{idx + 1} {p.get('part', '')}".strip(),
                                "duration": int(p.get("duration") or 0),
                                "part_index": idx,
                            })
                    elif ugc_season.get("sections"):
                        eps = []
                        for sec in ugc_season.get("sections", []):
                            eps.extend(sec.get("episodes") or [])
                        if len(eps) > 1:
                            for idx, ep in enumerate(eps):
                                queue_items.append({
                                    "bvid": ep.get("bvid") or bvid,
                                    "cid": ep.get("cid") or vdata["cid"],
                                    "title": ep.get("title") or vdata.get("title", ""),
                                    "duration": int((ep.get("arc") or {}).get("duration") or 0),
                                    "part_index": idx,
                                })

                if not queue_items:
                    queue_items = [{
                        "bvid": bvid,
                        "cid": vdata["cid"],
                        "title": vdata.get("title", ""),
                        "duration": int(vdata.get("duration") or 0),
                        "part_index": 0,
                    }]
                if part_index == 0 and len(queue_items) > 1 and ugc_season.get("sections") and len(pages) <= 1:
                    for i, q in enumerate(queue_items):
                        if q["bvid"] == bvid:
                            part_index = i
                            break
                if part_index == 0 and len(queue_items) > 1 and queue_items[0]["duration"] < 25:
                    for i, q in enumerate(queue_items):
                        if q["duration"] >= 30:
                            part_index = i
                            break
                chapters = _extract_chapters_from_view(vdata) if len(queue_items) == 1 else []

        if cancel_evt and cancel_evt.is_set():
            return None, queue_items

        part_index = max(0, min(part_index, len(queue_items) - 1))
        cur = queue_items[part_index]

        # 2. 获取 DASH 最高码率 mp4a 音轨
        t_pu = time.monotonic()
        with _BILI.get(
            "https://api.bilibili.com/x/player/playurl",
            params={"bvid": cur["bvid"], "cid": cur["cid"], "fnval": 16},
            timeout=4.0,
        ) as r_play:
            if r_play.status_code == 412:
                _record_source_stat("bili", False, rate_limited=True)
                return None, queue_items
            r_play.raise_for_status()
            pj = r_play.json()
            pcode = pj.get("code")
            if pcode == -404:
                _mark_bvid_failed(cur["bvid"], "playurl_-404", ttl_sec=1800.0)
                MEDIA_INDEX.invalidate_bvid(cur["bvid"])
                return None, queue_items
            if pcode != 0:
                return None, queue_items
            tracks = ((pj.get("data") or {}).get("dash") or {}).get("audio") or []
            mp4a_tracks = [a for a in tracks if a.get("codecs", "").startswith("mp4a")]
            if not mp4a_tracks:
                _mark_bvid_failed(cur["bvid"], "no_mp4a", ttl_sec=600.0)
                return None, queue_items
            mp4a_tracks.sort(key=lambda a: int(a.get("bandwidth") or 0), reverse=True)
            best_track = mp4a_tracks[0]
            candidate_urls = [best_track["baseUrl"]] + list(best_track.get("backupUrl") or [])
        if trace:
            trace.bili_playurl_ms = (trace.bili_playurl_ms or 0.0) + (time.monotonic() - t_pu) * 1000.0

        if cancel_evt and cancel_evt.is_set():
            return None, queue_items

        # 3. 过滤合法域名并优选节点：优先 .bilivideo.com / .bilivideo.cn，将经常返回 403 的 akamaized.net 排在末尾备用
        primary_urls = []
        fallback_urls = []
        for u in candidate_urls:
            host = urllib.parse.urlsplit(u).hostname or ""
            if not u.startswith("https://"):
                continue
            if host.endswith((".bilivideo.com", ".bilivideo.cn")):
                primary_urls.append(u)
            elif host == "upos-hz-mirrorakam.akamaized.net":
                fallback_urls.append(u)
        valid_urls = primary_urls + fallback_urls
        if not valid_urls:
            return None, queue_items

        headers = {"User-Agent": _BASE_HEADERS["User-Agent"], "Referer": _BASE_HEADERS["Referer"]}
        safe_name = re.sub(r'[\\/:*?"<>|\x00-\x1f]+', "_", intent.query or cur["title"])[:60]
        allow_disk_cache = (intent.mode == "single" and cur["duration"] <= 600)
        use_adts = bool(FFMPEG_BIN)
        ext = "aac" if use_adts else "m4a"
        mime = "audio/aac" if use_adts else "audio/mp4"
        save_path = os.path.join(AUTO_CACHE_DIR, f"{safe_name}.{ext}") if allow_disk_cache else None
        meta_extra = {
            "cache_key": intent.cache_key(),
            "source": "B站",
            "title": cur["title"],
            "duration": cur["duration"],
            "bvid": cur["bvid"],
            "cid": cur["cid"],
        }

        token = _register_stream_token(
            valid_urls, headers, allow_disk_cache, save_path, meta_extra,
            remux_adts=use_adts, ext=ext, mime=mime, trace=trace,
        )
        if cancel_evt and cancel_evt.is_set():
            close_unused_prebuffers()
            return None, queue_items

        parse_time = time.monotonic() - t_all
        _record_source_stat("bili", True, parse_time * 1000.0)

        res = PlayResult(
            ok=True,
            mode=intent.mode,
            query=intent.query,
            search_keyword=intent.search_keyword,
            source="B站",
            url=f"http://{get_lan_ip()}:{MUSIC_HTTP_PORT}/stream/{token}",
            title=cur["title"],
            duration_sec=cur["duration"],
            bvid=cur["bvid"],
            cid=cur["cid"],
            parse_time=parse_time,
            first_byte_time=0.0,
            is_multipart=len(queue_items) > 1,
            part_index=part_index,
            part_total=len(queue_items),
            chapters=chapters,
            codec=best_track.get("codecs", ""),
            bandwidth=int(best_track.get("bandwidth") or 0),
            token=token,
        )
        # 写入 L3 长期本地索引
        MEDIA_INDEX.put(intent, res, queue_items)
        return res, queue_items
    except Exception as exc:
        print(f"B站解析 bvid={bvid} 异常: {type(exc).__name__}", flush=True)
        return None, queue_items


def _preload_next_track_bg(queue: list[dict], next_idx: int, intent: MusicIntent):
    if not queue or next_idx < 0 or next_idx >= len(queue):
        return
    item = queue[next_idx]
    key = (item["bvid"], item["cid"])
    if key in PLAY_STATE._preloaded:
        return
    try:
        res, _ = _bili_resolve_bvid(item["bvid"], intent, part_index=next_idx, known_cid=item.get("cid", 0), known_title=item.get("title", ""), known_duration=item.get("duration", 0))
        if res and res.ok:
            PLAY_STATE._preloaded[key] = res.url
    except Exception:
        pass


# ==================== YouTube 备用检索（连接池 + 预缓冲复用） ====================
def _youtube_lookup(intent: MusicIntent, fast: bool, trace: Optional[PerfTrace] = None) -> Optional[PlayResult]:
    t0 = time.monotonic()
    kw = intent.search_keyword
    if intent.mode == "single" and len(kw) <= 4:
        kw = f"{kw} 官方MV"

    flat_opts = {"quiet": True, "no_warnings": True, "extract_flat": True, "socket_timeout": 7}
    if fast:
        flat_opts.update(extractor_retries=0, extractor_args={"youtubetab": {"skip": ["webpage"]}})

    target_url = None
    target_title = kw
    target_dur = 0
    try:
        with yt_dlp.YoutubeDL(flat_opts) as ydl:
            res = ydl.extract_info(f"ytsearch5:{kw}", download=False)
            entries = (res or {}).get("entries") or []
            for e in entries:
                if not e:
                    continue
                dur = int(e.get("duration") or 0)
                t_low = (e.get("title") or "").casefold()
                if intent.mode == "single":
                    if dur > 600 or (0 < dur < 45):
                        continue
                    if any(w in t_low for w in ("合集", "串烧", "连播", "完整演唱会")):
                        continue
                elif intent.mode in ("artist_collection", "theme_playlist", "concert", "timed_content"):
                    if 0 < dur < 600:
                        continue
                vid = e.get("id") or e.get("url")
                if vid:
                    target_url = vid if str(vid).startswith("http") else f"https://www.youtube.com/watch?v={vid}"
                    target_title = e.get("title") or kw
                    target_dur = dur
                    break
    except Exception:
        return None

    search_time = time.monotonic() - t0
    if not target_url:
        return None

    t1 = time.monotonic()
    stream_opts = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "format": "bestaudio[ext=m4a][protocol=https]/bestaudio[ext=m4a]/bestaudio/best",
        "js_runtimes": {"node": {}},
        "socket_timeout": 8,
    }
    if fast:
        stream_opts.update(
            socket_timeout=6, extractor_retries=0,
            extractor_args={"youtube": {"player_skip": ["configs", "initial_data"], "skip": ["dash"]}},
        )
    try:
        with yt_dlp.YoutubeDL(stream_opts) as ydl:
            info = ydl.extract_info(target_url, download=False)
            audio_url = info.get("url")
            ext = info.get("ext") or "m4a"
            http_headers = info.get("http_headers") or {}
            actual_dur = int(info.get("duration") or target_dur or 0)
            actual_title = info.get("title") or target_title
            safe_base = re.sub(r'[\\/:*?"<>|]+', "_", intent.query or actual_title).strip()[:60] or "song"
            allow_disk_cache = (intent.mode == "single" and actual_dur <= 600)
            save_path = os.path.join(AUTO_CACHE_DIR, f"{safe_base}.{ext}") if allow_disk_cache else None

            if not audio_url or info.get("protocol") not in ("https", "http"):
                return None

            meta_extra = {
                "cache_key": intent.cache_key(),
                "source": "YouTube",
                "title": actual_title,
                "duration": actual_dur,
                "bvid": "",
                "cid": 0,
            }
            token = _register_stream_token(
                [audio_url], http_headers, allow_disk_cache, save_path, meta_extra,
                remux_adts=False, ext=ext, mime=("audio/mp4" if ext == "m4a" else "audio/mpeg"), trace=trace,
            )
            parse_time = time.monotonic() - t1
            _record_source_stat("yt", True, (search_time + parse_time) * 1000.0)
            return PlayResult(
                ok=True, mode=intent.mode, query=intent.query, search_keyword=kw,
                source="YouTube", url=f"http://{get_lan_ip()}:{MUSIC_HTTP_PORT}/stream/{token}",
                title=actual_title, duration_sec=actual_dur,
                search_time=search_time, parse_time=parse_time,
                first_byte_time=0.0, token=token,
            )
    except Exception:
        return None


# ==================== 语音中间态预检索（仅预热 L2 搜索，绝不提前播放） ====================
def _presearch_sync(intent: MusicIntent):
    try:
        if not intent or intent.action != "play" or not intent.query:
            return
        # 若 L4 或 L3 已命中则无需联网预搜索
        if find_local_song(intent.query, intent.mode, intent.version_pref):
            return
        if MEDIA_INDEX.get_by_intent(intent):
            return
        _bili_search_candidates(intent)
    except Exception:
        pass


def schedule_presearch(intent: MusicIntent):
    """异步后台预检索（只填 L2 缓存，不下载音频、不触发播放）"""
    _BG_POOL.submit(_presearch_sync, intent)


# ==================== 本地毫秒级歌手+歌名智能纠错系统 ====================
ARTIST_SONGS_CATALOG: dict[str, list[str]] = {
    "周杰伦": [
        "晴天", "七里香", "青花瓷", "稻香", "夜曲", "以父之名", "止战之殇", "告白气球",
        "花海", "一路向北", "枫", "发如雪", "东风破", "兰亭序", "珊瑚海", "明明就",
        "搁浅", "简单爱", "爱在西元前", "双截棍", "本草纲目", "听妈妈的话", "彩虹",
        "最长的电影", "不能说的秘密", "说好不哭", "烟花易冷", "红尘客栈", "菊花台",
        "千里之外", "半岛铁盒", "暗号", "龙卷风", "星晴", "园游会", "轨迹", "蒲公英的约定",
    ],
    "周传雄": ["寂寞沙洲冷", "黄昏", "青花", "关不上的窗", "冬天的秘密", "我的心太乱", "男人海洋", "记事本", "弱水三千"],
    "张学友": ["吻别", "只想一生跟你走", "一路上有你", "一千个伤心的理由", "遥远的她", "饿狼传说", "祝福", "她来听我的演唱会", "心如刀割", "相思风雨中", "每天爱你多一些", "情书", "蓝雨"],
    "林俊杰": ["江南", "曹操", "可惜没如果", "修炼爱情", "不为谁而作的歌", "她说", "背对背拥抱", "小酒窝", "醉赤壁", "美人鱼", "一千年以后", "豆浆油条", "学不会"],
    "陈奕迅": ["十年", "浮夸", "红玫瑰", "富士山下", "爱情转移", "K歌之王", "好久不见", "淘汰", "孤勇者", "你的背包", "稳稳的幸福", "因为爱情", "单车", "明年今日"],
    "beyond": ["海阔天空", "光辉岁月", "真的爱你", "喜欢你", "大地", "不再犹豫", "长城", "情人", "Amani", "灰色轨迹", "冷雨夜", "谁伴我闯荡"],
    "刘德华": ["忘情水", "冰雨", "笨小孩", "爱你一万年", "一起走过的日子", "男人哭吧不是罪", "天意", "练习", "来生缘", "中国人", "恭喜发财"],
    "王菲": ["红豆", "匆匆那年", "传奇", "我愿意", "容易受伤的女人", "约定", "旋木", "人间", "流年", "如愿", "天空"],
    "邓紫棋": ["泡沫", "光年之外", "喜欢你", "句号", "倒数", "来自天堂的魔鬼", "多远都要在一起", "后会无期", "摩天动物园"],
    "孙露": ["离别的车站", "酒干倘卖无", "光辉岁月", "小小新娘花", "怕什么孤单", "黄玫瑰", "漂洋过海来看你", "寂寞天使"],
    "毛不易": ["消愁", "像我这样的人", "平凡的一天", "借", "无问", "牧马城市", "入海", "不染"],
    "薛之谦": ["演员", "认真的雪", "丑八怪", "绅士", "刚刚好", "意外", "天外来物", "你还要我怎样"],
    "许嵩": ["清明雨上", "素颜", "断桥残雪", "玫瑰花的葬礼", "有何不可", "庐州月", "灰色头像", "多余的解释"],
    "五月天": ["倔强", "突然好想你", "知足", "温柔", "恋爱ing", "干杯", "后来的我们", "拥抱", "你不是真正的快乐"],
    "刀郎": ["驼铃", "2002年的第一场雪", "冲动的惩罚", "西海情歌", "情人", "罗刹海市", "披着羊皮的狼", "手心里的温柔", "花妖"],
}

_TRAD_TO_SIMP = str.maketrans("戰殤傷鄉愛戀風聽夢紅藍髮與離別陳張劉鄧學倫傑華東無為這說嗎麼", "战殇伤乡爱恋风听梦红蓝发与离别陈张刘邓学伦杰华东无为这说吗么")


def _norm_pinyin(text: str) -> str:
    s = (text or "").translate(_TRAD_TO_SIMP).strip().casefold()
    if not s:
        return ""
    if _lazy_pinyin is None:
        return s
    py = "".join(_lazy_pinyin(s))
    # 模糊音归并（处理南方/台湾/口语 ASR 常见同音近音误识别）
    py = py.replace("zh", "z").replace("ch", "c").replace("sh", "s")
    py = py.replace("ang", "an").replace("eng", "en").replace("ing", "in")
    return py


def _edit_dist(a: str, b: str) -> int:
    if a == b:
        return 0
    if not a or not b:
        return max(len(a), len(b))
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        curr = [i]
        for j, cb in enumerate(b, 1):
            curr.append(min(prev[j] + 1, curr[j - 1] + 1, prev[j - 1] + (0 if ca == cb else 1)))
        prev = curr
    return prev[-1]


def _get_artist_song_pool(artist: str) -> list[str]:
    a_low = (artist or "").strip().casefold()
    songs: list[str] = []
    seen = set()
    if a_low in ARTIST_SONGS_CATALOG:
        for s in ARTIST_SONGS_CATALOG[a_low]:
            if s.casefold() not in seen:
                seen.add(s.casefold())
                songs.append(s)
    # 动态融合历史成功播放记录（仅收录标题中明确包含该歌名的有效记录，绝不把之前识别错的“止止/寂寞沙”当成标准歌名）
    for h in MEMORY.data.get("recent_history", []):
        if h.get("mode") == "single" and h.get("song"):
            if not a_low or (h.get("artist") or "").casefold() == a_low:
                sn = h["song"].strip()
                title = (h.get("title") or "").translate(_TRAD_TO_SIMP)
                if sn and len(sn) >= 2 and sn.casefold() in title.casefold() and not any(c.startswith(sn) and len(c) > len(sn) for c in songs):
                    if sn.casefold() not in seen:
                        seen.add(sn.casefold())
                        songs.append(sn)
    return songs


def correct_song_intent(intent: MusicIntent) -> tuple[Optional[MusicIntent], float, str]:
    """
    本地毫秒级歌手+歌名联合纠错（零大模型调用）：
    返回 (纠错后的 MusicIntent 或 None, 置信度 0~1, 纠错原因)
    """
    if not intent or intent.mode != "single" or not intent.song:
        return None, 0.0, ""
    raw_song = intent.song.translate(_TRAD_TO_SIMP).strip()
    pool = _get_artist_song_pool(intent.artist)
    if not pool:
        return None, 0.0, ""

    # 已精确命中曲库则无需纠错
    for cand in pool:
        if cand.casefold() == raw_song.casefold():
            return None, 1.0, "exact_in_catalog"

    raw_py = _norm_pinyin(raw_song)
    best_cand = ""
    best_conf = 0.0
    best_reason = ""

    # 1. 同音字 / 模糊音精准匹配（如：七里乡->七里香、青花池->青花瓷、以父之明->以父之名）
    for cand in pool:
        cand_py = _norm_pinyin(cand)
        if cand_py == raw_py and len(raw_song) >= 2:
            best_cand, best_conf, best_reason = cand, 0.96, "pinyin_exact"
            break
        # 拼音编辑距离 <= 1 且字数一致
        if len(cand) == len(raw_song) and len(raw_song) >= 2:
            d = _edit_dist(raw_py, cand_py)
            if d <= 1:
                conf = 0.90 if d == 1 else 0.96
                if conf > best_conf:
                    best_cand, best_conf, best_reason = cand, conf, "pinyin_near"

    # 2. 歌名截断前缀匹配（如：周传雄 寂寞沙 -> 寂寞沙洲冷）
    if best_conf < 0.85 and len(raw_song) >= 2:
        prefix_hits = [c for c in pool if c.startswith(raw_song) and len(c) > len(raw_song)]
        if len(prefix_hits) == 1:
            best_cand, best_conf, best_reason = prefix_hits[0], 0.90, "prefix_unique"
        elif not prefix_hits and len(raw_song) == 2 and raw_song[0] == raw_song[1]:
            # 处理叠字误识别截断（如“止止”去重尾字为“止”，仅在该歌手曲库中首字匹配唯一时给高置信度）
            ch0 = raw_song[0]
            first_hits = [c for c in pool if c.startswith(ch0)]
            if len(first_hits) == 1:
                best_cand, best_conf, best_reason = first_hits[0], 0.82, "dup_char_prefix_unique"

    if best_cand and best_conf >= 0.78:
        kw = f"{intent.artist} {best_cand}".strip() if intent.artist else best_cand
        if intent.version_pref == "cover":
            kw += " 翻唱"
        elif intent.version_pref == "dj":
            kw += " DJ"
        elif intent.version_pref == "live":
            kw += " 现场"
        corrected = MusicIntent(
            action="play",
            mode="single",
            raw_text=intent.raw_text,
            query=f"{intent.artist} {best_cand}".strip() if intent.artist else best_cand,
            artist=intent.artist,
            song=best_cand,
            search_keyword=kw,
            version_pref=intent.version_pref,
        )
        return corrected, best_conf, best_reason
    return None, 0.0, ""


def _score_bili_fuzzy_single(results: list[dict], intent: MusicIntent) -> list[dict]:
    """第 6 级策略：B 站有限模糊匹配（歌手命中 + 歌名字符/拼音覆盖 >= 60%，仍严格过滤 DJ/翻唱/鼓谱/合集）"""
    scored: list[dict] = []
    artist_low = intent.artist.casefold()
    song_chars = [c for c in intent.song.translate(_TRAD_TO_SIMP) if c.strip()]
    if not song_chars:
        return []
    for item in results:
        bvid = item.get("bvid")
        if not bvid or _is_bvid_failed(bvid):
            continue
        raw_title = re.sub("<[^>]+>", "", item.get("title", "")).strip()
        title_low = raw_title.translate(_TRAD_TO_SIMP).casefold()
        author_low = (item.get("author") or "").casefold()
        dur = _parse_bili_duration(item.get("duration") or "")
        if dur < 60 or dur > 540:
            continue
        if artist_low and (artist_low not in title_low and artist_low not in author_low):
            continue
        if any(w in title_low and w not in intent.raw_text.casefold() for w in NON_ORIGINAL_WORDS):
            continue
        hit_cnt = sum(1 for c in song_chars if c.casefold() in title_low)
        cov = hit_cnt / len(song_chars)
        if cov < 0.6:
            continue
        score = cov * 50.0 + (20.0 if 120 <= dur <= 360 else 8.0) - MEMORY.recent_play_penalty(bvid)
        scored.append({"bvid": bvid, "title": raw_title, "duration": dur, "play": int(item.get("play") or 0) if str(item.get("play") or "").isdigit() else 0, "score": round(score, 2)})
    scored.sort(key=lambda x: x["score"], reverse=True)
    return scored


# ==================== 统一智能检索核心（8级B站优先策略 + 本地纠错 + 2路并行） ====================
def _try_bili_candidates_parallel(
    candidates: list[dict], intent: MusicIntent, skip_bvids: set[str],
    pick_random_top: bool, trace: Optional[PerfTrace], cancel_evt: Optional[threading.Event],
) -> tuple[Optional[PlayResult], list[dict]]:
    usable = [c for c in candidates if c["bvid"] not in skip_bvids and not _is_bvid_failed(c["bvid"])]
    if not usable or (cancel_evt and cancel_evt.is_set()):
        return None, []
    if pick_random_top and intent.mode in ("artist_collection", "theme_playlist", "medley") and len(usable) >= 2:
        top_score = usable[0]["score"]
        top_pool = [c for c in usable[:5] if c["score"] >= top_score - 18.0]
        if len(top_pool) >= 2:
            chosen = random.choice(top_pool)
            usable = [chosen] + [c for c in usable if c["bvid"] != chosen["bvid"]]

    winner_res = None
    winner_q: list[dict] = []
    for batch_start in range(0, min(6, len(usable)), 2):
        if cancel_evt and cancel_evt.is_set():
            break
        local_cancel = threading.Event()
        batch = usable[batch_start:batch_start + 2]
        futs = {
            _PARSE_POOL.submit(
                _bili_resolve_bvid, c["bvid"], intent, 0, 0, c.get("title", ""), int(c.get("duration") or 0), trace, local_cancel
            ): c
            for c in batch
        }
        try:
            for fut in concurrent.futures.as_completed(futs, timeout=5.5):
                if cancel_evt and cancel_evt.is_set():
                    local_cancel.set()
                    break
                res, q_items = fut.result()
                if res and res.ok:
                    winner_res = res
                    winner_q = q_items
                    local_cancel.set()
                    break
        except concurrent.futures.TimeoutError:
            local_cancel.set()
        if winner_res:
            break
    return winner_res, winner_q


def _resolve_intent_sync(
    intent: MusicIntent,
    skip_bvids: set[str] | None = None,
    pick_random_top: bool = True,
    trace: Optional[PerfTrace] = None,
    cancel_evt: Optional[threading.Event] = None,
) -> tuple[Optional[PlayResult], list[dict], list[dict]]:
    skip_bvids = skip_bvids or set()
    if trace:
        trace.raw_query = intent.query

    # 本地毫秒级歌名联合纠错（保留原词与纠错词，高置信度优先用纠错词命中 L4/L3/B站）
    corrected_intent, corr_conf, corr_reason = correct_song_intent(intent)
    if corrected_intent and trace:
        trace.corrected_query = corrected_intent.query
        print(f"✨ 本地歌名智能纠错 ({corr_reason}, conf={corr_conf:.2f}): '{intent.query}' -> '{corrected_intent.query}'", flush=True)

    intents_to_check = [intent] + ([corrected_intent] if corrected_intent else [])

    # ---- 1. L4 本地完整音频缓存 ----
    if intent.mode == "single" and not skip_bvids and intent.version_pref in ("", "original"):
        for it_chk in intents_to_check:
            local = find_local_song(it_chk.query, mode="single", version_pref=it_chk.version_pref)
            if local:
                rel_url, song_title = local
                if trace:
                    trace.cache_hit = True
                    trace.cache_level = "L4"
                    trace.source = "本地缓存"
                    trace.stream_mode = "local_file"
                    trace.token = urllib.parse.unquote(rel_url)
                    trace.t_url_ready = time.monotonic()
                    trace.state = "URL_READY"
                return PlayResult(
                    ok=True, mode="single", query=it_chk.query, search_keyword=it_chk.search_keyword,
                    source="本地缓存", url=f"http://{get_lan_ip()}:{MUSIC_HTTP_PORT}/{rel_url}",
                    title=song_title, cached=True, cache_level="L4", token=urllib.parse.unquote(rel_url),
                ), [], []

    # ---- L1 当前会话直链缓存 ----
    if not skip_bvids:
        with _STREAM_LOCK:
            for it_chk in intents_to_check:
                ck = it_chk.cache_key()
                for token, meta in list(_STREAM_REGISTRY.items()):
                    if meta.get("cache_key") == ck and meta.get("until", 0) > time.time():
                        if trace:
                            trace.cache_hit = True
                            trace.cache_level = "L1"
                            trace.source = meta.get("source", "B站")
                            trace.token = token
                            trace.stream_mode = "adts_remux" if (meta.get("remux_adts") and FFMPEG_BIN) else "direct_stream"
                            trace.t_url_ready = time.monotonic()
                            trace.state = "URL_READY"
                            meta["trace"] = trace
                        return PlayResult(
                            ok=True, mode=it_chk.mode, query=it_chk.query, search_keyword=it_chk.search_keyword,
                            source=meta.get("source", "B站"),
                            url=f"http://{get_lan_ip()}:{MUSIC_HTTP_PORT}/stream/{token}",
                            title=meta.get("title") or it_chk.query,
                            duration_sec=int(meta.get("duration") or 0),
                            bvid=meta.get("bvid", ""),
                            cid=int(meta.get("cid") or 0),
                            cached=True, cache_level="L1", token=token,
                        ), [], []

    # ---- 2. L3 历史成功播放索引（跳过搜索与视频详情） ----
    if not skip_bvids:
        for it_chk in intents_to_check:
            l3 = MEDIA_INDEX.get_by_intent(it_chk)
            if l3 and not _is_bvid_failed(l3["bvid"]):
                res, q_items = _bili_resolve_bvid(
                    l3["bvid"], it_chk, part_index=0,
                    known_cid=int(l3.get("cid") or 0),
                    known_title=l3.get("title", ""),
                    known_duration=int(l3.get("duration") or 0),
                    trace=trace, cancel_evt=cancel_evt,
                )
                if res and res.ok:
                    res.cached = True
                    res.cache_level = "L3"
                    if trace:
                        trace.cache_hit = True
                        trace.cache_level = "L3"
                        trace.source = "B站"
                    return res, [], q_items

    if cancel_evt and cancel_evt.is_set():
        return None, [], []

    # ---- 3~6. B 站多策略优先检索（原始精准 -> 纠错精准 -> 有限模糊匹配） ----
    bili_backoff = time.time() < _SOURCE_STATS["bili"]["backoff_until"]
    candidates: list[dict] = []
    search_time = 0.0
    from_l2 = False

    if not bili_backoff:
        # 策略 3：B 站原始关键词精准搜索（若高置信度纠错 >=0.88 则优先直接用纠错词，省一次无效搜索）
        ordered_intents = ([corrected_intent, intent] if (corrected_intent and corr_conf >= 0.88) else intents_to_check)
        for idx_try, it_try in enumerate(ordered_intents):
            if cancel_evt and cancel_evt.is_set():
                return None, candidates, []
            cands, st_t, fl2 = _bili_search_candidates(it_try, trace=trace)
            search_time += st_t
            if cands:
                candidates = cands
                from_l2 = fl2
                if fl2 and trace and not trace.cache_level:
                    trace.cache_hit = True
                    trace.cache_level = "L2"
                winner_res, winner_q = _try_bili_candidates_parallel(cands, it_try, skip_bvids, pick_random_top, trace, cancel_evt)
                if winner_res and winner_res.ok:
                    winner_res.search_time = search_time
                    if fl2:
                        winner_res.cache_level = "L2"
                    if trace:
                        trace.source = "B站"
                    return winner_res, cands, winner_q

        # 策略 6：单曲 B 站有限模糊匹配（仍严格排除 DJ/翻唱/鼓谱/合集，避免轻易掉进慢速 YouTube）
        if intent.mode == "single" and not (cancel_evt and cancel_evt.is_set()):
            raw_fuzzy = _bili_search_raw((corrected_intent or intent).search_keyword)
            fuzzy_cands = _score_bili_fuzzy_single(raw_fuzzy, corrected_intent or intent)
            if fuzzy_cands:
                winner_res, winner_q = _try_bili_candidates_parallel(fuzzy_cands, corrected_intent or intent, skip_bvids, False, trace, cancel_evt)
                if winner_res and winner_res.ok:
                    winner_res.search_time = search_time
                    if trace:
                        trace.source = "B站"
                    return winner_res, fuzzy_cands, winner_q

    if cancel_evt and cancel_evt.is_set():
        return None, candidates, []

    # ---- 7. YouTube 备用（明确记录回退原因） ----
    fb_reason = "bili_rate_limited_backoff" if bili_backoff else "bili_all_strategies_no_playable_match"
    if trace:
        trace.fallback_reason = fb_reason
    yt_target = corrected_intent or intent
    print(f"B站未命中 [{yt_target.mode}:{yt_target.search_keyword}] (reason={fb_reason})，切换 YouTube 备用源", flush=True)
    yt_res = _youtube_lookup(yt_target, fast=True, trace=trace)
    if not yt_res and not (cancel_evt and cancel_evt.is_set()):
        yt_res = _youtube_lookup(yt_target, fast=False, trace=trace)
    if yt_res and yt_res.ok:
        if trace:
            trace.source = "YouTube"
        return yt_res, candidates, []

    return None, candidates, []


async def resolve_music_intent(
    intent: MusicIntent,
    skip_bvids: set[str] | None = None,
    pick_random_top: bool = True,
    trace: Optional[PerfTrace] = None,
    cancel_evt: Optional[threading.Event] = None,
) -> tuple[Optional[PlayResult], list[dict], list[dict]]:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, _resolve_intent_sync, intent, skip_bvids, pick_random_top, trace, cancel_evt)


async def resolve_queue_part(bvid: str, intent: MusicIntent, part_index: int, trace: Optional[PerfTrace] = None) -> Optional[PlayResult]:
    loop = asyncio.get_running_loop()
    res, _ = await loop.run_in_executor(None, _bili_resolve_bvid, bvid, intent, part_index, 0, "", 0, trace, None)
    return res


def schedule_preload_next():
    st = PLAY_STATE
    if not st.queue or len(st.queue) <= 1 or not st.current_intent:
        return
    if st.play_mode == "single_loop":
        return
    next_idx = (st.queue_idx + 1) % len(st.queue)
    _BG_POOL.submit(_preload_next_track_bg, list(st.queue), next_idx, st.current_intent)


async def resolve_song_url(text: str) -> tuple[str | None, str, bool]:
    intent = parse_music_intent(text)
    if not intent or intent.action != "play" or not intent.query:
        return None, "", False
    res, _, _ = await resolve_music_intent(intent)
    if res and res.ok:
        return res.url, res.title or intent.query, res.cached
    return None, intent.query, False
