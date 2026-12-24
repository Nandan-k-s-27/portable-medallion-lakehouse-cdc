# 2. The manifest is the watermark

**Decision.** The extractor keeps no watermark table. The next batch starts where the newest
manifest says.

**Why.** Files and a separate watermark are two writes, and a crash between them either loses rows or
lands them twice. One object written last is a single commit point.

**Cost.** Deleting manifests rewinds the extractor, and batch numbers start again from there. The loader
notices and refuses, because it would otherwise take the new files for loaded ones. Treat the landing zone as state and back it up.
