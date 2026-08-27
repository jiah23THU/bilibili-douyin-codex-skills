---
name: douyin-link-router
description: 自动识别并处理聊天中直接粘贴的抖音/Douyin 链接、分享文本或明确标注为抖音的作品 ID；包括 douyin.com、v.douyin.com、iesdouyin.com、v.iesdouyin.com，以及含 /video/、/root/search/、/jingxuan/search/ 或 modal_id= 的抖音 URL。默认路由到项目内固定的 douyin-content-ingest Skill，以匿名、无登录、无浏览器方式提取字幕；明确要求总结、分析、知识笔记或入库时才走知识库入口。
---

# 抖音链接自动路由

## 定位项目

按以下顺序确定项目根目录，并记为 `$ProjectRoot`：

1. 当前项目根目录含 `.agents/skills/douyin-content-ingest/SKILL.md` 时，使用当前项目根目录。
2. 环境变量 `BILIBILI_DOUYIN_PROJECT_ROOT` 指向上述结构时，使用该目录。
3. 两者都不存在时，报告 `fixed_agent_missing`，并请用户提供本仓库的克隆目录；不要搜索或改用其他抖音下载器。

把 `$ProjectRoot/.agents/skills/douyin-content-ingest` 视为唯一实现。触发后先完整读取其中的 `SKILL.md`，随后严格按该 Skill 的匿名、安全、缓存、完整性和故障处理契约执行。

## 路由

1. 识别 `douyin.com`、`v.douyin.com`、`iesdouyin.com`、`v.iesdouyin.com` 的 URL，以及抖音分享文本中的上述链接。识别 `/video/`、`/root/search/`、`/jingxuan/search/` 和 `modal_id=` 形式。
2. 只有在用户同时明确说明“抖音”时，才把单独的纯数字作品 ID 当作抖音输入。
3. 只有链接、分享文本或作品 ID，或者用户说“字幕、文稿、提取、转写”时，运行 `extract_douyin.py`。
4. 用户明确说“总结、分析、知识笔记、入库、个人知识库”时，运行 `knowledge_ingest.py`，并按固定 Agent 返回的 `next_command` 完成流程。
5. 只有用户明确要求重新抓取时才添加 `--fresh`；明确要求重新执行 ASR 时添加 `--fresh --rerun-asr`；明确要求高质量转写时添加 `--quality`；知识入口仅在明确要求重写笔记时添加 `--fresh --rewrite-note`。
6. 不因失败而启动浏览器、登录或切换未授权路径；按固定 Agent 的结构化错误说明失败类别。

## 固定命令

在 PowerShell 中从 `$ProjectRoot` 执行，并把用户的完整原始输入作为单个参数传递：

```powershell
$Python = Join-Path $ProjectRoot 'tools\douyin-downloader\.venv\Scripts\python.exe'
$Extract = Join-Path $ProjectRoot '.agents\skills\douyin-content-ingest\scripts\extract_douyin.py'
& $Python -B -X utf8 $Extract '<完整原始输入>'
```

总结或入库：

```powershell
$Python = Join-Path $ProjectRoot 'tools\douyin-downloader\.venv\Scripts\python.exe'
$Knowledge = Join-Path $ProjectRoot '.agents\skills\douyin-content-ingest\scripts\knowledge_ingest.py'
& $Python -B -X utf8 $Knowledge '<完整原始输入>'
```

不要调用历史诊断脚本 `login_douyin.py` 或 `chrome_douyin.py`，也不要调用网页搜索、浏览器控制或计算机控制工具。

## 返回结果

成功时简洁返回作品标题/ID、TXT/SRT/JSON 等实际产物路径、缓存或新采集状态、实际总耗时和关键复用状态。失败时返回固定 Agent 的真实错误类型，不得把元数据成功、下载成功或空字幕误报为完成。
