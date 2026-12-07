# Q47 — One paste: which DSE releases have two settings

**Status: READY (2026-10-07).** A46 is reviewed (`collect/REVIEW-ROUND3.md`, section "A46 (and A45-v2)"; its last part
proposes this question). Q47 is **one block to paste: no lab work, no DDL, no source reading, nothing typed by hand.**
The host memory rule of `AGENTS.md` does not apply.

**Why.** The runbook says the persistent hint window is on "in DSE 6.8 and 6.9", and gives one internode TLS setting
for DSE 6.8. The hint window was read in 6.8.65 and 6.9.26 only; the TLS setting in every 6.9 tag (Q46.2) but only in
6.8.65 among the 6.8 releases. This scan checks every 6.8 and 6.9 release.

### Q47.1 — The scan (the only step)

From the repository root (the directory that holds `AGENTS.md`), paste this block as it is. It checks that A47 does
not exist yet, scans the tags, writes the whole answer file (header, output, and the summary lines computed from the
output) and runs the checks:
~~~
A=docs/dse-to-cc5/collect/answers/A47-release-scan.md
if [ -e $A ]; then echo "STOP: A47 already exists"; else
cat > $A <<'END'
# Answers to Q47 — One paste: which DSE releases have two settings

| | |
|---|---|
| Questionnaire | `Q47-release-scan.md` |
| DSE version inspected | every `6.8.*` and `6.9.*` tag of `$HOME/dev/bdp` (release candidates left out) |
| Comparison baseline | n/a |
| Collector | bob |
END
printf '| Date | %s |\n' "$(date -u +%F)" >> $A
printf '| Completeness | 1 answered / 1 total (Q47.1) |\n\n' >> $A
printf '### Q47.1 — The scan\n\nColumns: tag, then the number of DSE source files under `dse-db/src/java` that name\n`hint_window_persistent_enabled`, `enable_legacy_ssl_storage_port`, `ssl_storage_port`.\n\n' >> $A
echo '```' >> $A
for t in $(git -C $HOME/dev/bdp tag -l --sort=v:refname '6.8.*' '6.9.*' | grep -v -- '-rc'); do echo "$t $(git -C $HOME/dev/bdp grep -l hint_window_persistent_enabled $t -- dse-db/src/java | wc -l) $(git -C $HOME/dev/bdp grep -l enable_legacy_ssl_storage_port $t -- dse-db/src/java | wc -l) $(git -C $HOME/dev/bdp grep -l ssl_storage_port $t -- dse-db/src/java | wc -l)"; done >> $A
echo '```' >> $A
printf '\nSummary (computed from the output above; tags whose last number is 0 were not really scanned):\n\n```\n' >> $A
awk '/^6\.8/ && $4>0 && $2>0 {print "first 6.8 tag whose first number is above 0: " $1; f=1; exit} END {if (!f) print "first 6.8 tag whose first number is above 0: none"}' $A >> $A.tmp
awk '/^6\.8/ && $4>0 && $3>0 {print "first 6.8 tag whose second number is above 0: " $1; f=1; exit} END {if (!f) print "first 6.8 tag whose second number is above 0: none"}' $A >> $A.tmp
awk '/^6\.[89][^ ]* [0-9]+ [0-9]+ 0$/ {z = z " " $1} END {print "tags whose last number is 0:" (z ? z : " none")}' $A >> $A.tmp
cat $A.tmp >> $A; rm -f $A.tmp; echo '```' >> $A
echo "== checks"; grep -c '^6\.8' $A; grep -c '^6\.9' $A
grep -E '^6\.8\.65 [1-9][0-9]* 0 [1-9]|^6\.9\.26 [1-9][0-9]* 1 [1-9]' $A | wc -l
tail -5 $A
fi
~~~
Expected, after `== checks`: three numbers, then the summary. The first two numbers (how many 6.8 and 6.9 tags) are
both above `0`, and the third is `2` (6.8.65 and 6.9.26 show what Q46 found). If the block prints `STOP`, or the
first or second number is `0`, or the third is not `2`, stop and report; do not commit. Write nothing else in the
file: Q47 needs no Evidence or Confidence block.

### Commit
```
git add docs/dse-to-cc5/collect/answers/A47-release-scan.md && git commit -m "A47: final" && git pull --rebase && git push
```
Then say "A47 done".
