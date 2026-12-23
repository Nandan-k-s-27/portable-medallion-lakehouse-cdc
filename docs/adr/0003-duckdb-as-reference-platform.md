# 3. DuckDB is the reference platform

**Decision.** The first complete build runs on DuckDB. The original plan started with Snowflake.

**Why.** It costs nothing, runs in CI and needs no account, so every claim in this repository can be
checked by whoever clones it. Shared SQL is limited to what both engines accept.

**Cost.** DuckDB says nothing about warehouse sizing or credits. Those numbers need a real account.
