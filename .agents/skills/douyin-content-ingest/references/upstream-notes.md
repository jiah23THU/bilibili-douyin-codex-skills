# 上游选择与运行边界

## 固定采集后端

- 正式后端：[`jiji262/douyin-downloader`](https://github.com/jiji262/douyin-downloader)
- 固定提交：`ef3ad18c2b50e38e534f72aabe2b3fbb0b3fadd7`
- 本地路径：`tools/douyin-downloader/`
- 采用原因：提供隔离 Python/FFmpeg/ASR 运行时并明确支持 Windows。日常单视频采集由项目层的匿名移动分享页 SSR 适配器完成，不调用其 Cookie、登录或浏览器路径。
- 项目层关闭上游的云端转写、数据库、评论、头像、封面和原声附件；正文统一进入现有本地 `faster-whisper` 质量门禁。
- 不自动跟随 `main`。升级前必须检查源码和许可证，更新固定提交与依赖锁，运行离线回归，再用一个真实链接完成冷运行和热缓存验收。

## 社区 Skill 与工具比较

| 方案 | 结论 |
|---|---|
| [`imlewc/video-to-subtitle-summary-skill`](https://github.com/imlewc/video-to-subtitle-summary-skill)，审查提交 `2c794d743545809479bb650492cdc08d4ad8ed15` | 功能最接近，覆盖抖音、本地 faster-whisper、SRT/TXT 和摘要；但抖音下载默认依赖有额度的 AI Douyin 或 TikHub，且没有本项目的不可变 raw、严格缓存、知识库事务和完整计时，只作结构参考。 |
| [`z-mio/ParseHub`](https://github.com/z-mio/ParseHub) | 轻量解析/下载候选，适合未来真实链接基准中的 fast-path 对比；当前不额外引入第二套采集依赖。 |
| 通用 [`yt-dlp`](https://github.com/yt-dlp/yt-dlp) downloader Skill | 只解决下载，不解决知识库链路；抖音提取仍有 fresh-cookie 失败案例，不进入实时默认降级链。 |
| [`Evil0ctal/Douyin_TikTok_Download_API`](https://github.com/Evil0ctal/Douyin_TikTok_Download_API) | 能力丰富但服务和依赖面较重，可作未来服务化备用，不适合当前本机单视频 MVP。 |

## 安全和已知限制

- 默认入口固定请求匿名 `iesdouyin.com/share/video/<aweme_id>/` SSR，精确匹配目标 `aweme_id + video`，从最低码率/H.264/通用播放地址中选择 URI，再构造匿名 540p 播放请求。任何空响应、错 ID、缺 URI 或媒体失败都直接结束。
- 提取器不读取或发送 Cookie，不读取环境登录态，不加载浏览器 profile，也不启动 Chrome/Edge。历史 `login_douyin.py` 与 `chrome_douyin.py` 仅作独立诊断，不在默认 Skill 调用链。
- FFmpeg 单次读取匿名媒体流，同时写出归档视频和 16 kHz 单声道 PCM，避免重复下载或二次完整解码。
- 永远不使用聊天中的账号密码、Cookie 或验证码。用户若已暴露密码，应先修改密码。
- 当前只保证单个普通视频；图文/图集、直播、主页、合集、评论和批量不在 MVP。
- 用户真实作品 `7644092563141487089` 已完成冷运行和知识入库：采集 `15.600 s`，完整知识入库 `154.478 s`；同一长链接热缓存 `0.0818 s`。
