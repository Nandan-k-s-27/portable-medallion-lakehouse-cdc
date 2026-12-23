# 1. One transaction per batch, from Bronze to Gold

**Decision.** Loading a batch writes Bronze, Silver, quarantine, Gold and the batch record in a
single transaction.

**Why.** There is no state in which Silver has a batch and Gold does not. After any failure the
recovery is always the same: run it again.

**Cost.** One role must write every layer, so the plan to give loading and transforming separate
roles is dropped. Readers still see Gold only. A very large first batch holds one long transaction.
