# Codex Agent Guide

- Treat this repository as a Bilibili/Douyin video-to-transcript and video-to-knowledge-note project.
- Use `$bilibili-content-ingest` for Bilibili URLs or BV identifiers.
- Use `$douyin-content-ingest` for Douyin URLs, share text, or explicitly identified work IDs.
- Preserve successful timestamped captures under `raw/`; do not overwrite them.
- Keep credentials, Cookies, virtual environments, model caches, downloaded media, transcripts, and personal notes out of source control.
- The default Douyin path is anonymous, no-login, and no-browser. Do not accept passwords, Cookies, tokens, or SMS codes.
- Run the relevant `scripts/setup.cmd`, Python compile checks, and offline tests after changing an ingest Skill.
- Do not run social write actions such as like, follow, comment, post, or delete unless the user explicitly requests them.
