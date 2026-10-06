# Answers to Q43 — Several data centers: source questions (stage 14 collection)

| | |
|---|---|
| Questionnaire | `Q43-multi-dc-collection.md` |
| DSE version inspected | `6.9.26` (tag `6.9.26`, commit `0c77b67`) |
| Secondary version (if any) | `6.8.65` (tag `6.8.65`, commit looked up below per question) |
| Comparison baseline | n/a (source questions only) |
| Collector | lab |
| Date | 2026-10-06 |
| Completeness | Q43.00 answered; Q43.01–Q43.12 in progress |

---

### Q43.00 — The host kernel log, read only (A42 follow-up)

**Answer.**
grep count (lines matching `oom|out of memory|blocked for more than|hung_task|free swap`): **9**.

Matching lines from `captures/q43/host-kernel-20261005-1605.txt`:

```
Oct 05 16:11:08 … kernel: dbus-broker invoked oom-killer: gfp_mask=0x140cca(GFP_HIGHUSER_MOVABLE|__GFP_COMP), order=0, oom_score_adj=200
Oct 05 16:11:08 … kernel: out_of_memory+0xfd/0x2f0
Oct 05 16:11:08 … kernel: Free swap  = 176kB
Oct 05 16:11:08 … kernel: Out of memory: Killed process 87336 (java) total-vm:14267784kB, anon-rss:5357836kB, file-rss:108kB, shmem-rss:0kB, UID:1000 pgtables:10824kB oom_score_adj:0
Oct 05 16:11:08 … kernel: oom_kill_process.cold+0xa/0xba
Oct 05 16:11:08 … kernel: __alloc_pages_slowpath.constprop.0+0xa5f/0xca0
```

(The remaining 3 matching lines are additional OOM kernel call-trace symbols.)

At 16:11:08 UTC — one second after A42's first write failure (16:11:07 UTC) — the host kernel's OOM killer, invoked by `dbus-broker`, killed process 87336 (`java`, UID 1000, anon-rss ~5.3 GB), with only 176 kB of swap remaining. CPU thermal throttling and GPU memory pressure (NVRM) lines also appear at 16:11:08.

**Confidence.** HIGH (direct kernel log evidence)

---

