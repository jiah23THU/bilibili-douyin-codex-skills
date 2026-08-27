# Upstream Notes

## Pinned source

- Repository: <https://github.com/public-clis/bilibili-cli>
- Pinned commit: `dbe28551930df43b633baa52e9639832aeada967`
- Commit description at setup time: `v0.6.2-4-gdbe2855`
- Python package version: `0.6.2`
- License: Apache-2.0; keep the upstream `LICENSE` inside `tools/bilibili-cli/`.
- The `public-clis` URL and `jackwener/bilibili-cli` currently resolve to the same code, while package metadata still names `jackwener`.

Do not update the pinned commit or dependency lock merely because a newer version exists. Read upstream changelog/issues, run its tests and this project's smoke test, then update the commit, lock, project docs, and skill together.

## Relevant commands

```text
bili status --json
bili login
bili video <BV|URL> --subtitle-timeline --json
bili video <BV|URL> --ai --json
bili video <BV|URL> --comments --json
bili audio <BV|URL> --segment 25 --output <DIR>
```

Machine output uses `{ok, schema_version, data, error}`. `video` data contains `video`, `subtitle`, `ai_summary`, `comments`, `related`, and `warnings`.

## Important implementation limits

- The tool does not download video files. Its audio command produces M4A or 16 kHz mono WAV segments, but it does not perform ASR.
- Video metadata is normalized and intentionally incomplete; cover, publication time, tags, and other upstream fields are absent.
- Subtitle, AI summary, and audio use only the first part of a multi-part video.
- The subtitle path chooses one track, preferring a language code containing `zh`; it cannot export all language tracks.
- The upstream CLI accepts a BV number or a URL containing a BV number. The project wrapper resolves common short links first.
- Optional extras can fail while the `video` command exits successfully. Always inspect `data.subtitle.available` and `data.warnings`; specifically, `comments=[]` plus warning code `comments_unavailable` is a failed request, not a successful video with zero comments.
- In structured output, `--subtitle-format srt` does not reliably render SRT text on this pinned main commit. The project wrapper renders SRT from `subtitle.items`.
- Non-TTY output defaults to YAML. The project wrapper always passes `--json` and sets UTF-8 explicitly because the upstream help command can fail under a Windows GBK console.

## Authentication and secrets

- Credential file: `~/.bilibili-cli/credential.json`.
- `SESSDATA` is needed for authenticated reads; `bili_jct` is additionally needed for write actions.
- Windows browser-cookie extraction is unreliable with newer Chromium encryption. Prefer `bili login` QR authentication.
- The credential JSON is plaintext. Never copy it into this project, source control, logs, notes, or chat.

## Current upstream risks

- [Issue #11](https://github.com/public-clis/bilibili-cli/issues/11): Chrome/Edge cookie extraction can fail on Windows.
- [Issue #16](https://github.com/public-clis/bilibili-cli/issues/16): audio output can be truncated. The wrapper reads the PCM payload (not only the WAV header), requires the fixed mono/16-bit/16 kHz format and 24–26 second non-final segments, then applies a bounded metadata-duration tolerance.
- [Issue #23](https://github.com/public-clis/bilibili-cli/issues/23): some DASH codecs can crash audio extraction.
- [PR #10](https://github.com/public-clis/bilibili-cli/pull/10): proposed structured subtitle-format fix remains unmerged.
- Bilibili API changes and HTTP 412 risk control can break commands even when local code is unchanged. Avoid rapid retries and broad requests.
