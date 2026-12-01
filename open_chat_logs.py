"""
小爱同学 / 豆包聊天记录可视化查看器（一键生成离线 HTML 并用默认浏览器打开）
"""
import datetime
import glob
import json
import os
import re

LOG_DIR = r"D:\open-xiaoai\chat_logs"
SERVICE_LOG = r"D:\open-xiaoai\doubao_service.log"
OUT_HTML = os.path.join(LOG_DIR, "index.html")


def load_all_logs() -> dict[str, list[dict]]:
    os.makedirs(LOG_DIR, exist_ok=True)
    by_date: dict[str, list[dict]] = {}

    # 1. 读取按天归档的 jsonl 日志
    for path in sorted(glob.glob(os.path.join(LOG_DIR, "*.jsonl"))):
        date_str = os.path.splitext(os.path.basename(path))[0]
        items = []
        with open(path, "r", encoding="utf-8", errors="ignore") as fp:
            for line in fp:
                line = line.strip()
                if not line:
                    continue
                try:
                    items.append(json.loads(line))
                except Exception:
                    pass
        if items:
            by_date[date_str] = items

    # 2. 如果还没有任何 jsonl，尝试从 doubao_service.log 提取历史对话作为补充
    if not by_date and os.path.exists(SERVICE_LOG):
        today = datetime.datetime.now().strftime("%Y-%m-%d")
        items = []
        with open(SERVICE_LOG, "r", encoding="utf-8", errors="ignore") as fp:
            for line in fp:
                s = line.strip()
                if s.startswith("💬 我说："):
                    items.append({"time": "--:--:--", "date": today, "role": "user", "text": s[5:]})
                elif s.startswith("🤖 豆包："):
                    items.append({"time": "--:--:--", "date": today, "role": "assistant", "text": s[5:]})
                elif s.startswith("🎵 "):
                    items.append({"time": "--:--:--", "date": today, "role": "action", "text": s[2:].strip()})
                elif s.startswith("🔥 唤醒成功"):
                    items.append({"time": "--:--:--", "date": today, "role": "system", "text": s[2:].strip()})
        if items:
            by_date[today] = items

    return by_date


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>小爱同学 × 豆包 每日聊天记录</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Microsoft YaHei", "Segoe UI", sans-serif;
    background: #f2f4f8;
    color: #1f2329;
    height: 100vh;
    display: flex;
    flex-direction: column;
  }
  header {
    background: #ffffff;
    border-bottom: 1px solid #e5e6eb;
    padding: 14px 24px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 12px;
    box-shadow: 0 2px 6px rgba(0,0,0,0.03);
  }
  .title {
    font-size: 18px;
    font-weight: 700;
    color: #1d2129;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .controls {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  select, input[type="text"] {
    padding: 8px 12px;
    border: 1px solid #d0d5dd;
    border-radius: 8px;
    font-size: 14px;
    background: #fff;
    outline: none;
  }
  select:focus, input:focus { border-color: #3370ff; }
  .stats {
    font-size: 13px;
    color: #646a73;
    background: #f5f6f7;
    padding: 6px 12px;
    border-radius: 20px;
  }
  main {
    flex: 1;
    overflow-y: auto;
    padding: 20px;
    max-width: 860px;
    width: 100%;
    margin: 0 auto;
  }
  .empty {
    text-align: center;
    color: #8f959e;
    margin-top: 80px;
    font-size: 15px;
    line-height: 1.8;
  }
  .msg-row {
    display: flex;
    flex-direction: column;
    margin-bottom: 14px;
  }
  .msg-row.user { align-items: flex-end; }
  .msg-row.assistant { align-items: flex-start; }
  .msg-row.system, .msg-row.action { align-items: center; margin: 10px 0; }
  .meta {
    font-size: 12px;
    color: #8f959e;
    margin-bottom: 4px;
    padding: 0 6px;
  }
  .bubble {
    max-width: 78%;
    padding: 10px 14px;
    border-radius: 14px;
    font-size: 15px;
    line-height: 1.6;
    word-break: break-word;
    white-space: pre-wrap;
    box-shadow: 0 1px 3px rgba(0,0,0,0.06);
  }
  .user .bubble {
    background: #3370ff;
    color: #ffffff;
    border-bottom-right-radius: 4px;
  }
  .assistant .bubble {
    background: #ffffff;
    color: #1f2329;
    border-bottom-left-radius: 4px;
  }
  .system .pill {
    font-size: 12px;
    color: #646a73;
    background: #e5e8ef;
    padding: 4px 12px;
    border-radius: 999px;
  }
  .action .pill {
    font-size: 12px;
    color: #0b6b3a;
    background: #daf5e6;
    padding: 4px 12px;
    border-radius: 999px;
  }
  mark {
    background: #ffe58f;
    color: #000;
    padding: 0 2px;
    border-radius: 3px;
  }
  footer {
    text-align: center;
    font-size: 12px;
    color: #8f959e;
    padding: 10px;
    border-top: 1px solid #e5e6eb;
    background: #fff;
  }
</style>
</head>
<body>
<header>
  <div class="title">🎙️ 小爱同学 × 豆包 每日聊天记录</div>
  <div class="controls">
    <select id="dateSelect"></select>
    <input type="text" id="searchInput" placeholder="搜索聊天关键词..." />
    <span class="stats" id="statsText">共 0 条</span>
  </div>
</header>
<main id="chatContainer"></main>
<footer>日志目录：D:\open-xiaoai\chat_logs ｜ 每次双击桌面「小爱聊天记录」自动加载最新对话</footer>

<script>
const LOGS = __LOGS_JSON__;
const dates = Object.keys(LOGS).sort().reverse();
const dateSelect = document.getElementById('dateSelect');
const searchInput = document.getElementById('searchInput');
const chatContainer = document.getElementById('chatContainer');
const statsText = document.getElementById('statsText');

if (dates.length === 0) {
  const opt = document.createElement('option');
  opt.value = '';
  opt.textContent = '暂无记录';
  dateSelect.appendChild(opt);
} else {
  const allOpt = document.createElement('option');
  allOpt.value = '__ALL__';
  allOpt.textContent = '全部日期 (' + dates.length + ' 天)';
  dateSelect.appendChild(allOpt);
  dates.forEach((d, idx) => {
    const opt = document.createElement('option');
    opt.value = d;
    opt.textContent = d + (idx === 0 ? ' (最新)' : '') + ' · ' + LOGS[d].length + ' 条';
    dateSelect.appendChild(opt);
  });
  dateSelect.value = dates[0];
}

function escapeHtml(s) {
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

function highlight(text, kw) {
  const safe = escapeHtml(text);
  if (!kw) return safe;
  const re = new RegExp('(' + kw.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + ')', 'gi');
  return safe.replace(re, '<mark>$1</mark>');
}

function render() {
  const sel = dateSelect.value;
  const kw = searchInput.value.trim();
  let items = [];
  if (sel === '__ALL__') {
    dates.slice().reverse().forEach(d => {
      LOGS[d].forEach(it => items.push({ ...it, _date: d }));
    });
  } else if (sel && LOGS[sel]) {
    items = LOGS[sel].map(it => ({ ...it, _date: sel }));
  }

  if (kw) {
    const low = kw.toLowerCase();
    items = items.filter(it => (it.text || '').toLowerCase().includes(low));
  }

  const chatCount = items.filter(i => i.role === 'user' || i.role === 'assistant').length;
  statsText.textContent = `显示 ${items.length} 条（对话 ${chatCount} 句）`;

  if (items.length === 0) {
    chatContainer.innerHTML = `<div class="empty">还没有聊天记录哦～<br>对着小爱音箱喊一声 <b>“小爱同学”</b> 聊两句，再双击桌面「小爱聊天记录」就能看到了！</div>`;
    return;
  }

  let html = '';
  for (const it of items) {
    const timeLabel = (sel === '__ALL__' ? `${it._date} ` : '') + (it.time || '');
    if (it.role === 'user') {
      html += `<div class="msg-row user"><div class="meta">我 · ${escapeHtml(timeLabel)}</div><div class="bubble">${highlight(it.text, kw)}</div></div>`;
    } else if (it.role === 'assistant') {
      html += `<div class="msg-row assistant"><div class="meta">豆包（小何）· ${escapeHtml(timeLabel)}</div><div class="bubble">${highlight(it.text, kw)}</div></div>`;
    } else if (it.role === 'action') {
      html += `<div class="msg-row action"><div class="pill">🎵 ${escapeHtml(timeLabel)} · ${highlight(it.text, kw)}</div></div>`;
    } else {
      html += `<div class="msg-row system"><div class="pill">🔥 ${escapeHtml(timeLabel)} · ${highlight(it.text, kw)}</div></div>`;
    }
  }
  chatContainer.innerHTML = html;
  chatContainer.scrollTop = chatContainer.scrollHeight;
}

dateSelect.addEventListener('change', render);
searchInput.addEventListener('input', render);
render();
</script>
</body>
</html>
"""


def build_html() -> str:
    logs = load_all_logs()
    html = HTML_TEMPLATE.replace("__LOGS_JSON__", json.dumps(logs, ensure_ascii=False))
    with open(OUT_HTML, "w", encoding="utf-8") as fp:
        fp.write(html)
    return OUT_HTML


def main():
    out = build_html()
    os.startfile(out)


if __name__ == "__main__":
    main()
