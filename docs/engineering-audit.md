# Engineering audit, 24 December 2026

Audited: commit `b2fc10a`. Fixed on branch `hardening/production-readiness`.

## Verdict

| Use | Verdict |
|---|---|
| DuckDB platform, data without real customers | **Approved with risks** (listed below) |
| Snowflake platform | **Not approved** until it has run on a real account. It has only run on an emulator |
| Real customer data, on any platform | **Not approved** until erasure and retention are solved |

No audit shows that software has no faults. This one found faults in its own fixes twice, which is a reason to
expect that some are left.

## How it was done

1. Six reviews of the original code: architecture, tests, security, performance, edge cases, operations.
2. Two validators tried to disprove each finding by reproducing it. None was rejected; some were narrowed.
3. Fixes to the code came with tests, and most of these were run against the old code first, to see them fail.
   The exceptions are the first auditor's corrections, whose tests were only run after the fix.
4. Two auditors who had written none of the fixes checked them on separate copies, undoing some to see
   whether a test noticed.
5. The auditors' findings were fixed, again with tests. These last corrections had no second independent audit.
6. Everything was run on real Postgres 18 and SeaweedFS, and in the container.

## Issues

50 issues: 40 fixed, 3 fixed in part, 6 documented as limits, 1 left open.

| Area | Most serious faults found | Now |
|---|---|---|
| Rebuild | It dropped every table before looking at the landed files; cut off, it could pass for finished | Files are verified first. A half-finished rebuild is refused or fails a data test |
| Landing zone | A replaced or emptied bucket was skipped without a word | Refused, before anything is written to it |
| Source database | After a restore, new changes were taken for old ones and lost | Refused. The runbook has the steps |
| Partner API | A page that did not advance looped for ever; one bad id blocked every later load | That source fails alone; the shop still lands |
| Manifests | Their content went into SQL and file paths unchecked | Every field is checked |
| Data tests | Nothing compared Gold with Silver: an empty fact table passed all 40 | 51 tests, with severities; a wrong number stops the answers |
| Returns | A return moved to another order line left the old line reduced | Both lines are recalculated |
| Contracts | A new column broke loading; a typo was ignored | Asks for a rebuild; typos and unsuitable rules are refused |
| Healthy days | An unfinished day or a deleted product stopped the answers | They pass |
| Operation | One exit code for everything, administrator login, no package or image | Exit codes, read-only login, wheel, image, deployment guide |

Fixed in part: image digests are not pinned and the vulnerability scan is not part of CI (a manual scan of
the locked dependencies on 24 December 2026 found none); two loaders at once are prevented on DuckDB but
not on Snowflake; the Snowflake stage is never cleaned.

## Faults in the fixes

- The first audits found, among others, a recovery in the runbook that led nowhere, a database restore that
  was still missed, and a check that would have stopped healthy shops for good.
- The first run on real Postgres found that ids were compared as text, so a shop with more than 999 changes
  was refused as "restored". No unit test could see it, because DuckDB reads that query differently.

## Results

| Check | Original | Now |
|---|---|---|
| Unit tests, DuckDB | 73 pass | 240 pass |
| Unit tests, emulated Snowflake | 34 pass | 57 pass, 37 skipped because they test shared code |
| Integration tests, Postgres 18 and S3 look-alike | pass in CI | 20 pass |
| README commands, with the partner drill, replay and rebuild | pass in CI | pass, run by hand on the Compose stack |
| Container against the Compose stack | did not exist | 4 batches, 51 of 51 data tests |
| Wheel outside the repository | did not work | loads its contracts, SQL and tests |

The unit tests were run in parts, because the laptop was short of memory. After the last change, which
touched only the extractor, the extractor, integration, README and container runs were repeated; the others
were not.

## What was not tested

- Snowflake itself: cost, speed, rights, rounding of very large numbers, masking.
- AWS S3. Only SeaweedFS was used. Creating a bucket outside `us-east-1` is expected to fail; create it yourself.
- This branch on Linux in CI, until it is pushed. The container did run on Linux.
- Volumes above the small profile, and long operation on a schedule.
- `05_roles.sh` on a managed database without a superuser.

## Open risks

| Risk | Consequence | What to do |
|---|---|---|
| Personal data is never erased | A deleted customer stays in every layer | Decide on retention before loading real customers |
| `full_name` is in Gold | Everyone who reads Gold sees names | Remove it if no report needs it |
| Landing zone lost and change log trimmed | History cannot be rebuilt | Back up the landing zone; keep it complete |
| Two Snowflake loaders at once | Rows could double | Let the scheduler allow one run |
| Days without any order are not reported | A silent source is noticed only by the freshness and total checks | Watch `shop_extracted_within_26_hours` |
| Amounts above about 90 trillion | DuckDB can lose the last cent; the total checks should report it | None needed for a shop |
| Own contracts without a column that Gold uses | A rebuild fails after the tables were dropped | Try changed contracts on a copy first |

## Before the first deployment

Any lakehouse made by an earlier version needs `medallion load --rebuild` once. Then follow
[deployment](deployment.md).
