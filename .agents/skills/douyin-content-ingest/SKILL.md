---
name: douyin-content-ingest
description: 匿名、无登录、无浏览器地从抖音/Douyin 单个普通视频链接、分享文本或作品 ID 极速提取并归档元数据和媒体，复用本地 ASR 生成 TXT/SRT/JSON 文稿，并以幂等方式写入个人知识库、索引和分阶段计时。用户给出抖音链接并要求提取内容、字幕、文稿、总结、知识笔记、个人知识库入库、重新抓取、高质量转写或复用极速流程时使用。
---

# 抖音内容极速入库

## 默认入口

把用户提供的作品 ID、完整分享文本或 URL 原样传给固定入口：

```powershell
& 'tools\douyin-downloader\.venv\Scripts\python.exe' `
  '.agents\skills\douyin-content-ingest\scripts\knowledge_ingest.py' `
  '<作品 ID、分享文本或 URL>'
```

默认使用 fast 配置并优先查完整知识库缓存。作品 ID 或可直接读出 `aweme_id` 的长链接命中知识库缓存时立即返回，不联网、不下载、不启动 ASR，也不重写笔记或索引。首次遇到的短链只联网展开一次并保存本地别名；后续相同短链直接复用别名，只有别名缺失或无效时才重新展开。

缓存未命中时固定使用匿名移动分享页 SSR，不读取 Cookie、账号或浏览器 profile，不返回登录步骤，也不启动任何浏览器。匿名页面或媒体流不可用时直接给出结构化失败。

只需要原始文稿、不需要知识笔记时，调用同目录的 `extract_douyin.py`。只有用户明确要求重新抓取/重新产出时使用 `--fresh`：它一定重新下载并创建新快照；若新 PCM 与同作品旧快照逐字节一致、ASR 配置与当前运行时也一致，则复用已严格验证的 TXT/SRT/JSON，并在三份文稿哈希一致时自动刷新既有知识正文与来源。要强制重新执行 ASR，使用 `--fresh --rerun-asr`；要强制重新整理笔记，使用 `--fresh --rewrite-note`；只有用户明确要求更高转写质量时使用 `--quality`。

## 固定流程

1. 规范化作品 ID、分享文本或 URL；作品 ID 和长链接直接取得 `aweme_id`，短链优先查本地别名，首次未命中时只联网展开一次并保存别名。
2. 按 `aweme_id` 查知识库和严格采集缓存。只复用通过 ID、哈希、媒体时长、PCM 和 ASR 时间轴校验的完整快照。
3. 新来源请求 `iesdouyin.com/share/video/<aweme_id>/` 的匿名移动 SSR，只接受 `aweme_id` 精确一致且含普通 `video` 的对象；优先选择最低码率播放 URI，再构造匿名 540p 播放地址。任何失败都不得回退到详情 API、Cookie、登录或浏览器。默认不抓封面、头像、原声附件、评论、主页、合集或批量内容。
4. 用运行时内置 FFmpeg 单次读取匿名媒体流，同时保存视频并生成 16 kHz、单声道 PCM，避免“先完整下载、再重复读视频”的串行开销。普通新来源使用已缓存的 `large-v3-turbo`：fast 为顺序 beam 1，quality 为顺序 beam 5。强制重产同一作品时，只有 PCM 哈希、profile、请求设备/精度、模型快照、依赖锁和 ASR primitives 全部一致，才复制经过账本复核的既有文稿；否则自动执行完整 ASR。
5. 保存不可变快照到 `raw/douyin/<aweme_id>/<capture-time>/`，工作草稿放在 `work/douyin/<aweme_id>/`。
6. 新视频或变化后的文稿会返回 `complete_note_then_finalize`、草稿路径和 `next_command`。阅读完整文稿，补全草稿中的知识内容后运行该命令。`--fresh` 得到与已入库版本字节一致的三份文稿时，程序沿用稳定笔记路径、替换新来源清单并直接 finalizer，无需重复分析。
7. finalizer 完成来源 QA、金融免责声明检查、按作品 ID 幂等注册、抖音索引区块更新和分阶段计时。`reuse_complete`、`knowledge_base_complete` 或重跑 finalizer 时的 `already_complete` 均表示该次请求已经结束。

不要手工编辑自动索引区块或机器注册表。不要把 `metadata_only`、下载成功或音频存在误报成已经取得正文；只有 `asr_complete` 才能进入知识笔记流程。

## 输出与计时

每个成功快照至少保留原始请求、原始平台响应、规范元数据、视频、PCM 音频、TXT/SRT/JSON 文稿、manifest、SHA-256 完成标记和采集计时。自动文稿必须标明“未经人工校对”，数字和专有名词应回看原视频核实。

向用户报告冷运行、强制重产或缓存命中的实际墙钟时间，不虚构尚未测量的时间。阶段至少覆盖：链接解析/缓存、元数据、视频下载、媒体校验与音频准备、本地 ASR/安全复用、笔记分析/安全复用、知识库提交、QA、开销和总时间；同时报告 `asr_reused` 与 `note_reused`。

## 匿名与安全

固定入口和默认提取器不读取 Cookie、环境登录态或浏览器 profile，也没有登录/浏览器降级分支。`login_douyin.py` 与 `chrome_douyin.py` 仅保留为历史独立诊断工具，不能由本 Skill 的默认入口调用。

不索取、不接受、不使用抖音账号密码、Cookie 或短信验证码。若用户在聊天中发出密码，提醒立即修改密码；不要将其传给任何程序。不得执行点赞、关注、评论、发布、删除等写操作。

## 范围与故障处理

当前 MVP 只保证单个普通视频。图文/相册、直播、作者主页、合集和批量链接必须明确拒绝或说明尚未支持，不能伪装为无字幕视频进入知识库。

若失败，先区分 `invalid_input`、`unsupported_content`、`network_error` 和 `integrity_error`。匿名 SSR、短链展开或媒体流失败直接结束，不得触发登录或浏览器；完整性失败不得降级为成功缓存。上游选择、固定提交、升级门禁和社区方案比较见 `references/upstream-notes.md`。
