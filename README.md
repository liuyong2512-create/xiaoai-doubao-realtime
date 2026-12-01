# 小爱音箱 Pro (LX06) 刷机改造：接入火山引擎豆包端到端实时语音大模型

本项目记录并打包了将 **小米小爱音箱 Pro（型号：`LX06`，ROM `v1.94.13`）** 通过 `open-xiaoai` 底层刷机开启固化 SSH 后，接入 **火山引擎「豆包端到端实时语音大模型（1.2.1.1）」+「豆包搜索（Custom 版实时联网）」** 的完整落地代码与实操指南。

---

## ✨ 核心特性

1. **硬件级 0.1 秒极速唤醒**：复用小爱音箱原厂 4 麦克风阵列「小爱同学」远场唤醒能力，无损静音原版小爱提示音（`/data/sound` 软链接替换），本机 0ms 缓存播报小何台湾腔「在喔」，同时后台并行建立火山引擎实时语音会话。
2. **真·端到端实时语音 + 实时联网**：直连 `wss://openspeech.bytedance.com/api/v3/realtime/dialogue`（`volc.speech.dialog`），支持 **豆包搜索 `web_custom_api`** 实时查询新闻、赛事、天气，支持自定义常住城市定位。
3. **精准防回声与随时秒打断**：按 24kHz PCM 实际播放时长精准屏蔽音箱回声（杜绝自言自语），采用 50ms 实时节流推送；播报中途喊 **「小爱同学」** 或 **「停一下」** 0.1 秒内瞬间闭嘴。
4. **免 VIP 全网免费听歌 + 原厂酷狗/米家分流**：内置 `music_player.py`（基于 `yt-dlp` 自动拉取完整版音频 + 本地曲库 `4398` HTTP 直推），说“播放周杰伦的歌曲/Beyond的海阔天空”自动免 VIP 播放完整版并缓存秒播；唤醒“小爱同学”时瞬间强停音乐不盖人声；说“用酷狗播放/调音量/定闹钟/开关家电”自动转交原厂底层执行。
5. **每日聊天记录可视化查看器 & 极速退下**：按天自动归档 `chat_logs/YYYY-MM-DD.jsonl` 并实时刷新微信气泡风离线网页（支持按日期切换与关键词搜索），桌面一键双击即可查看；说“休息 / 退下 / 拜拜”瞬间回“好的”并秒退回 0 Token 待机。
6. **省 Token 与零 Docker 轻量运行**：纯 Python 3.12 原生运行（无需 Docker、无需 Visual Studio 编译），待机全在本地离线运行（0 Token 消耗），25 秒无对话自动结束会话。

---

## 📁 目录结构

```text
xiaoai-doubao-realtime/
├── doubao_server.py        # 豆包端到端实时语音服务端（零硬编码密钥）
├── music_player.py         # 免 VIP 全网免费点歌（yt-dlp）与本地曲库 HTTP 服务
├── open_chat_logs.py       # 每日聊天记录微信气泡风网页查看器
├── config.example.json     # 配置文件模板（复制为 config.json 填入密钥）
├── keywords.txt            # sherpa-onnx 本地唤醒词与打断词表
├── requirements.txt        # Python 依赖列表
├── scripts/
│   ├── flash_lx06.ps1      # LX06 高速自动抓取与一键刷机脚本
│   ├── mute_xiaoai_tip.sh  # 音箱端：无损静音原版小爱“哎/我在”提示音（可逆）
│   ├── open_chat_logs.vbs  # 桌面一键无黑框打开每日聊天记录
│   ├── start_doubao.bat    # Windows 一键启动脚本
│   └── start_doubao_silent.vbs # Windows 开机静默自启动脚本（UTF-8）
└── README.md               # 本文档
```

---

## 🛠️ 改造全流程记录

### 1. 硬件刷机（LX06 开启固化 SSH）
1. 撕开 LX06 底部防滑垫，拧下 6 颗螺丝，抽出内胆，找到主板左下角隐藏的 **Micro-USB** 接口。
2. 下载 `Amlogic Flash Tool v6.0.0`，运行 `AMLogic driver installer.exe` 勾选安装 **`USB Driver (WorldCup)`**。
3. 下载与当前固件版本一致的 [open-xiaoai](https://github.com/idootop/open-xiaoai/releases) 补丁固件（本机为 `LX06_1.94.13_patched.squashfs`），命名为 `root_patched.squashfs` 放入工具 `bin/` 目录。
4. 先保持音箱断电、插好 Micro-USB 数据线，运行 `scripts/flash_lx06.ps1`，再插上 12V 电源，脚本自动完成 `bootdelay=15`、`boot_part=boot0` 与 `system0` 刷写（原厂系统安全保留在 `system1`）。

### 2. 音箱端配置（SSH 一次性完成）
刷机重启联网后，SSH 登录音箱（默认密码 `open-xiaoai`）：
```bash
ssh -o HostKeyAlgorithms=+ssh-rsa root@<音箱IP>
```
在音箱内执行：
```bash
# 1. 配置本机电脑服务端地址（建议在路由器固定电脑局域网 IP）
mkdir -p /data/open-xiaoai
echo 'ws://<电脑局域网IP>:4399' > /data/open-xiaoai/server.txt

# 2. 下载客户端与开机自启脚本
curl -sSfL -o /data/open-xiaoai/client https://gitee.com/idootop/artifacts/releases/download/open-xiaoai-client/client
chmod +x /data/open-xiaoai/client
curl -sSfL -o /data/init.sh https://gitee.com/idootop/artifacts/releases/download/open-xiaoai-client/boot.sh
chmod +x /data/init.sh

# 3. （可选，推荐）无损静音原版小爱“哎/我在”提示音（随时可用 ln -sfn /usr/share/sound-vendor/XiaoMi /data/sound 恢复）
sh scripts/mute_xiaoai_tip.sh
```

### 3. 火山引擎开通与电脑端部署
1. 前往火山引擎控制台：
   - 开通 **「豆包端到端实时语音大模型」**（免费试用含 1,000,000 tokens，建议开启按量后付费无缝衔接），获取 `App ID` 与 `Access Token`。
   - 开通 **「豆包搜索（Custom 版）」**（每月含 500 次免费搜索），创建搜索 API Key（`volc_websearch_api_key`）。
2. 安装 Python 依赖并准备离线 KWS 模型（从 `open-xiaoai` Releases 下载 `vad-kws-models/models.zip` 解压到 `models/`）：
   ```bash
   pip install -r requirements.txt
   ```
3. 复制配置模板并填入你自己的密钥与常住城市：
   ```bash
   cp config.example.json config.json
   ```
4. 运行服务端：
   ```bash
   python doubao_server.py
   ```
5. （可选）将 `scripts/start_doubao_silent.vbs` 的快捷方式放入 Windows 启动目录（`shell:startup`）即可实现每天开机后台静默自启动。

---

## 🙏 致谢
- [idootop/open-xiaoai](https://github.com/idootop/open-xiaoai)：提供 LX06 补丁固件与音箱端 Rust 音频流客户端。
- [kslr/xiaoai-plus](https://github.com/kslr/xiaoai-plus)：参考其火山引擎豆包端到端实时语音二进制协议帧格式。
- [k2-fsa/sherpa-onnx](https://github.com/k2-fsa/sherpa-onnx)：提供轻量级离线关键词唤醒能力。
