---
name: bilibili-content-ingest
description: 从哔哩哔哩/Bilibili 视频链接或 BV 号提取并归档视频元数据、字幕 TXT/SRT、B站 AI 摘要，在无字幕时用本地 ASR 生成文稿，并可写入个人知识库索引、记录各阶段耗时。用户给出 B站链接并要求获取内容、字幕、文稿、总结、知识笔记、个人知识库入库、批量入库、计时、登录排障或复用固定提取流程时使用。
---

# Bilibili 内容极速入库

## 默认固定入口

用户给出链接并要求处理或放入个人知识库时，从项目根目录只运行这一条：

```powershell
$KnowledgeScript = '.\.agents\skills\bilibili-content-ingest\scripts\knowledge_ingest.py'
& '.\tools\bilibili-cli\.venv\Scripts\python.exe' $KnowledgeScript '<Bilibili URL 或 BV 号>'
```

把完整链接作为一个带引号的参数直接传给 `python.exe`；不要用批处理转发包含 `&` 的 URL。根据 JSON 的 `action` 继续：

- `reuse_complete`：同一 BV 已有完整知识笔记，直接返回现有笔记；不要联网、下载、ASR 或重写索引。
- `complete_note_then_finalize`：读取 JSON 指出的 `source_file`，一次性补完 `draft_path` 中全部 TODO，然后运行 JSON 给出的 `next_command`。
- `knowledge_base_complete`：笔记、BV 唯一索引、注册表、QA 和分阶段计时均已完成。

默认是极速模式：按 BV 复用完成结果；新视频先找官方字幕，无字幕时跳过非必需的 B站 AI 摘要请求，下载音频并用 `large-v3-turbo`、CUDA/FP16、顺序上下文、beam 1 转写。RTX 4090 上最终严格版的 989 秒样例从启动到文稿落盘实测 30.141 秒（下载/IO/完整性门禁 5.803 秒、ASR 23.934 秒、包装/调度 0.404 秒）；最终门禁合入后重复原始提取 20 次热缓存中位数为 6.800 毫秒，完整知识笔记为 1.200 毫秒。需要重新采集用 `--fresh`；需要原 beam-5 质量路径用 `--quality`。批量参数只可显式用于待校对草稿，finalizer 不允许其直接入库。

用户只要原始字幕/文稿、不要求知识库时，使用低一层完整提取入口：

```powershell
$ExtractScript = '.\.agents\skills\bilibili-content-ingest\scripts\extract_bilibili.py'
& '.\tools\bilibili-cli\.venv\Scripts\python.exe' $ExtractScript '<Bilibili URL 或 BV 号>'
```

两个入口都优先提取官方字幕。首次 ASR 会把模型缓存到 `tools/asr-models/`，后续复用；音频不上传第三方服务。

首次安装或环境损坏时运行：

```powershell
& '.\.agents\skills\bilibili-content-ingest\scripts\setup.cmd'
```

需要直接调用上游命令时，始终通过 UTF-8 包装器：

```powershell
& '.\.agents\skills\bilibili-content-ingest\scripts\bili.cmd' status --json
```

## 工作流

1. 运行默认知识库入口；短链会先解析为 BV 号。
2. 优先检查 `action`；只有需要新正文时才继续检查 `content_status`，不要只看进程退出码。
3. 缓存命中时使用注册表指定的既有笔记；新来源使用 JSON 指定的采集目录，不要靠“最新目录”猜测。
4. `subtitle_complete` 可直接进入知识笔记整理；以 `subtitle.txt` 为内容源，以 `subtitle.srt` 做时间定位。
5. `asr_complete` 表示自动转写完成；以 `transcript.txt` 为内容源，以 `transcript.srt` 做时间定位，并明确“未经人工校对”。
6. `ai_summary_only` 只表示拿到平台摘要，不是逐字稿；在成品中明确来源层级。
7. `audio_pending_asr` 表示只有音频材料，完整入口未能完成 ASR；不要把它写成正文已取得。
8. `metadata_only` 表示正文仍未取得；先处理认证，再判断音频或上游请求为何失败。
9. 生成知识笔记时引用同一采集目录下的 `manifest.md`、正文 TXT 和 SRT；金融/交易内容保留 `finance-v1` 固定免责声明。
10. 只复用带固定配置指纹、完成标记和文件哈希的快照；首次请求返回的 video.bvid/id 必须与请求 BV 相等，随后才用 items 规范化字幕正文并校验 SRT；WAV 必须是连续 25 秒分段、固定 16 kHz 单声道 PCM、payload 未截断且视频/PCM/ASR 解码三种时长吻合；评论的 metadata/request/video BV 必须一致，失败不能冒充“成功但零评论”。任一门禁失败均不进入 ASR/缓存/知识库。

## 个人知识库入库

本项目默认把用户要求“处理并入知识库”的成功来源继续整理为知识笔记；用户只要求原始提取时才停在采集目录。

1. 仅在 `subtitle_complete` 或 `asr_complete` 后生成笔记；默认入口会执行此门禁。
2. 读取 [references/knowledge-note-template.md](references/knowledge-note-template.md)，只读一次实际文稿并补完自动生成的草稿。
3. 不手工编辑索引。运行 `--finalize <knowledge-job.json>`，由脚本按 BV 幂等写入最终笔记、`知识库索引.md` 和 `knowledge-registry.json`。
4. 区分视频主张、可计算事实、外部核验与待验证项。默认不做外部检索；只有用户要求核验或笔记确实陈述当前事实时才用官方一手来源。
5. 每条视频不更新 roadmap、project-map、feature 或 handoff；只有程序、目录或长期流程发生变化时才更新项目文档。
6. finalizer 自动记录采集/音频、ASR、笔记分析与写作、索引收尾、QA、开销和总墙钟时间，并拒绝 TODO、缺失来源、重复 BV 或缺失金融免责声明的笔记。
7. 同一 BV 的未完成 job 自动续用而不覆盖（`--fresh` 明确跳过续用）；短链只解析一次并把 BV 绑定到同一把锁。finalize 使用崩溃自动释放的操作系统锁和带原件/阶段哈希、活事务 CAS 的持久化日志。任何新 finalize 都先在全局锁内语义验证并恢复全部遗留事务，避免跨 BV 提交被旧日志回滚；进程或电脑中断后直接重跑同一命令。

## 认证

Windows 上把临时 PNG 二维码登录作为主路径，浏览器 Cookie 自动提取只作便利优化：

```powershell
$QrLoginScript = '.\.agents\skills\bilibili-content-ingest\scripts\qr_login.py'
& '.\tools\bilibili-cli\.venv\Scripts\python.exe' $QrLoginScript
& '.\.agents\skills\bilibili-content-ingest\scripts\bili.cmd' status --json
```

脚本输出 `QR_IMAGE=<临时路径>` 后，用本地图片查看工具把该 PNG 显示给用户；继续轮询同一进程。登录成功或过期时脚本会删除临时图片。不要让用户在聊天中粘贴账号密码、Cookie、`SESSDATA`、`bili_jct` 或完整凭据文件；不要把 `~/.bilibili-cli/credential.json` 复制到项目。

## 选项

```powershell
# 默认完整知识库入库；命中既有 BV 时秒级返回
... knowledge_ingest.py '<URL>'

# 强制重新采集并重做笔记
... knowledge_ingest.py '<URL>' --fresh

# 需要原 beam=5 质量路径时使用
... knowledge_ingest.py '<URL>' --fresh --quality

# 草稿完成后执行；路径来自 start JSON 的 next_command
... knowledge_ingest.py --finalize '<knowledge-job.json>'

# 低层入口：无字幕时保存 AI 摘要和 ASR-ready 音频片段，但暂不转写
... ingest_bilibili.py '<URL>' --fallback all

# 对已有 audio/seg_*.wav 的采集目录恢复本地转写
... transcribe_audio.py '<采集目录>'

# 已有转写产物时默认拒绝覆盖；仅在确认重做该临时/失败目录时显式允许
... transcribe_audio.py '<采集目录>' --force

# 实验性批量草稿（更快，但可能漏句/反转术语，不能直接 finalize）
... extract_bilibili.py '<URL>' --fresh --batch-size 16

# 完整入口只准备音频，不执行 ASR
... extract_bilibili.py '<URL>' --no-asr

# 原始提取也默认复用；强制生成新快照
... extract_bilibili.py '<URL>' --fresh

# 同时保存热门评论（默认不取，减少请求和噪声）
... ingest_bilibili.py '<URL>' --include-comments

# 只做元数据和字幕探测，不启用备用路径
... ingest_bilibili.py '<URL>' --fallback none
```

不要默认抓评论、相关推荐、收藏夹或时间线。不要执行点赞、投币、三连、关注、发动态或删动态，除非用户明确要求相应写操作。

## 失败处理

- 若 `subtitle.available=false` 且未认证，先二维码登录后重试。
- 若已认证仍无字幕，完整入口会自动进入音频与本地 ASR 兜底。
- 若音频命令失败，或 WAV 参数、编号、单段长度、实际 PCM payload、总时长任一校验不通过，不进入 ASR；不要只信 WAV header。
- `draft` profile 只可辅助粗读，必须重新用默认 fast 或 `--quality` 转写后才能进入知识库。
- 若时间轴 QA 报告丢弃孤立越界尾段，以清理后的 TXT/SRT/JSON 为正式自动文稿；其他越界、倒序或重叠直接判失败，属于确定性内容错误，不回退到 CPU 重跑。
- finalizer 报来源、路径、注册表或 timing 错误时先修复该 job；不要手工绕过 QA 或直接改自动索引区块。
- 若上次 finalize 被强制终止，保留 `work/bilibili/<BV>/finalize-transaction.json`，直接重跑同一 `next_command` 让程序自动恢复；不要手工删日志或半成品。
- 本地 ASR 默认自动发现 Windows 上已安装的 CUDA/cuDNN，优先 `cuda/float16`，失败时回退 `cpu/int8`。
- 上游 API 返回 412/风控时停止密集重试，等待后再运行。
- 多 P 视频当前只处理第一 P；用户需要全量时必须明确报告该限制。

更新上游版本、排查 Windows 认证、短链、多 P、SRT 或音频问题时，读取 [references/upstream-notes.md](references/upstream-notes.md)。生成知识笔记时读取 [references/knowledge-note-template.md](references/knowledge-note-template.md)。
