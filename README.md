# 小爱音箱 Pro (LX06) 刷机改造：接入火山引擎豆包端到端实时语音大模型

本项目记录并打包了将 **小米小爱音箱 Pro（型号：`LX06`，ROM `v1.94.13`）** 通过 `open-xiaoai` 底层刷机开启固化 SSH 后，接入 **火山引擎「豆包端到端实时语音大模型（1.2.1.1）」+「豆包搜索（Custom 版实时联网）」** 的完整落地代码与实操指南。

---

## ✨ 核心特性

1. **硬件级极速唤醒 + 统一台湾腔小何音色**：复用小爱音箱原厂 4 麦克风阵列「小爱同学」远场唤醒，全链路统一使用原装台湾腔“小何”女声（`zh_female_xiaohe_jupiter_bigtts`），唤醒本地 0ms 回复单字“在”，预加载 25 条高频本地短语音库与动态缓存，彻底替代小米原厂 `tts_play.sh`。
2. **真·端到端实时语音 + 采集端防回声 + 9 秒防丢字缓冲**：直连 `wss://openspeech.bytedance.com/api/v3/realtime/dialogue`（`1.2.1.1`）+ 豆包搜索 `web_custom_api` 实时联网；采集端实时防回声过滤杜绝“在”字回录，内置 9 秒内存环形缓冲防止建连期丢首字，支持独立 `session_seq` 隔离与异常自动恢复。
3. **智能点歌与 B 站优先零转码流式播放**：`music_player.py` 支持单曲 / 歌手合集 / 串烧 / 主题歌单 / 演唱会 / 指定时长 6 大模式与 16 种语音控制（上一首/下一首/换合集/换版本/循环模式/暂停继续/定时停止/断点续播）；内置本地 `pypinyin` 歌名联合纠错、四级缓存（L1 会话 / L2 搜索合并 / L3 持久索引 / L4 本地单曲缓存）、2 路并行候选解析，以及针对 LX06 的 `ffmpeg -c:a copy -f adts` 零转码实时拆包（根除 DASH fMP4 Range 扫描风暴，1 次请求秒播）。
4. **自然点歌拦截 + 每日聊天记录可视化查看器**：支持“放、放个、来个、听个、我想听”等自然口语点歌，点歌瞬间并行回复“好的”并拦截无关 AI 回答；按天归档 `chat_logs/YYYY-MM-DD.jsonl` 并实时刷新微信气泡风离线网页。
5. **省 Token 与零 Docker 轻量运行**：纯 Python 3.12 原生运行（无需 Docker、无需 Visual Studio 编译），待机全在本地离线运行（0 Token 消耗），25 秒无对话自动结束会话。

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
