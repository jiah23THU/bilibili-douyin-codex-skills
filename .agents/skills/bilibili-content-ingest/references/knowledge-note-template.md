# Knowledge-note template

`knowledge_ingest.py` generates the source fields and section skeleton after `subtitle_complete` or `asr_complete`. Fill its `draft_path`; do not recreate the boilerplate manually.

## File and index

- Replace every TODO in the generated draft after one targeted read of the actual TXT/SRT.
- Run `knowledge_ingest.py --finalize <knowledge-job.json>`; it chooses/reuses the stable final path.
- Do not hand-edit the auto-index table. The finalizer updates exactly one row per BV and `knowledge-registry.json`.

## Required source fields

- Video title, BV, canonical URL, author.
- Capture directory and actual `subtitle.txt` or `transcript.txt` path.
- Transcript type: official/platform subtitle or local ASR.
- Date and verification status.
- For ASR, state that it is not line-by-line human reviewed and record unresolved ambiguities.

## Default fast sections

1. 速读结论
2. 时间线索引
3. 核心概念与适用前提
4. 方法或论证流程
5. 风险、误区与失效条件
6. 检查清单
7. 视频主张、事实与待验证项
8. ASR 校正与歧义（仅 ASR）
9. 最值得记住的结论

Adapt headings to the material; preserve the source traceability and claim layers.

## Claim discipline

- Phrase source-only claims as `视频主张` or `作者认为`.
- Do not convert demonstrations, historical examples, or promotional language into verified facts.
- For finance/trading, retain the generated `finance-v1` disclaimer. Do not perform routine web research; use current official primary sources only when the user asks for verification or the note asserts a current rule as fact.
- Keep formulas and derived explanations distinguishable from the video's exact words.

## Timings

The finalizer writes schema-v2 wall-clock timings in `work/bilibili/<BV>/`, leaving successful `raw/` captures immutable. Atomic stages are cache lookup, source acquisition/audio I/O, local ASR, note analysis/writing, index finalize, QA, and overhead; their sum must equal `total_seconds` within 0.01 seconds. Do not update feature docs or handoff for each video.
