# Bilibili & Douyin Codex Skills

面向 Codex 的 Bilibili/抖音单视频提取、字幕归档、本地 ASR 与知识笔记工作流。

## 包含内容

- `.agents/skills/bilibili-content-ingest/`：Bilibili 字幕优先、音频与本地 ASR 回退、缓存校验和知识入库。
- `.agents/skills/douyin-content-ingest/`：抖音匿名、无登录、无浏览器提取，本地 ASR、缓存校验和知识入库。
- `user-skills/douyin-link-router/`：可选的用户级隐式路由 Skill；让任意聊天中的抖音链接自动进入项目 Skill。
- 每个 Skill 的 `agents/openai.yaml`：Codex Agent 界面元数据。

本仓库不包含账号凭据、Cookie、个人知识笔记、下载视频、ASR 模型、虚拟环境或上游工具仓库。

## 环境

- Windows PowerShell
- Git
- Python 3.10+
- NVIDIA CUDA GPU 为推荐配置；CPU 可用但本地 ASR 较慢
- FFmpeg 由抖音运行时依赖提供

## 安装项目 Skill

克隆后在仓库根目录运行：

```powershell
& '.\.agents\skills\bilibili-content-ingest\scripts\setup.cmd'
& '.\.agents\skills\douyin-content-ingest\scripts\setup.cmd'
```

安装脚本会克隆并锁定所需的上游工具版本，然后创建各自的 `.venv`。上游项目保留各自许可证；不要把生成的 `tools/`、`.venv/`、`raw/`、`work/` 或凭据提交到 Git。

## 可选：安装全局抖音链接路由

把 `user-skills/douyin-link-router` 复制到 Codex 用户 Skill 目录：

```powershell
Copy-Item -Recurse -Force '.\user-skills\douyin-link-router' "$env:CODEX_HOME\skills\douyin-link-router"
[Environment]::SetEnvironmentVariable(
  'BILIBILI_DOUYIN_PROJECT_ROOT',
  (Resolve-Path '.').Path,
  'User'
)
```

重启 Codex 以刷新 Skill 列表。若未设置 `CODEX_HOME`，通常可将目标改为 `$HOME\.codex\skills\douyin-link-router`。

## 使用

在 Codex 中显式调用：

```text
Use $bilibili-content-ingest to extract this Bilibili video: <URL>
Use $douyin-content-ingest to extract this Douyin video: <URL>
```

安装全局路由后，可直接粘贴抖音链接。默认只提取字幕；明确写“总结、分析、知识笔记或入库”才进入知识库流程。

## 安全边界

- 不要提交 `~/.bilibili-cli/credential.json`。
- 固定抖音入口不读取 Cookie、不要求账号密码、不启动浏览器。
- `login_douyin.py` 与 `chrome_douyin.py` 仅为历史诊断代码，不在默认调用链。
- 发布前建议使用 GitHub Secret Scanning 或本地密钥扫描器再检查一次。

## 许可证

当前发布包未附加作者自有代码许可证。在选择 MIT、Apache-2.0 或其他许可证前，公开仓库默认保留全部权利。上游依赖仍遵循其各自许可证。
