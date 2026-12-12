#!/usr/bin/env python3
"""Checks that the crash tests have teeth.

Removes each fsync / directory sync in the engine, one at a time, runs the
crash test suite, and reports whether the tests caught the bug. Every line
should say CAUGHT. Run from the repository root.
"""
import re
import subprocess
import sys

MUTATIONS = [
    ("src/db.rs", "        if r.is_ok() && sync {\n            r = wal.sync();\n        }", "", "WAL fsync on sync writes"),
    ("src/db.rs", "    let size = b.finish()?;\n    fs.sync_dir(dir)?;", "    let size = b.finish()?;", "dir fsync after L0 flush"),
    ("src/db.rs", "            st.wal.as_mut().unwrap().sync()?;\n", "", "old WAL fsync at memtable switch"),
    ("src/db.rs", "            f.sync()?;\n            self.fs.sync_dir(&self.dir)?;\n            Ok(LogWriter::new(f))",
     "            Ok(LogWriter::new(f))", "dir fsync after creating a WAL"),
    ("src/version.rs", "        w.add_record(&edit.encode())?;\n        w.sync()?;", "        w.add_record(&edit.encode())?;", "manifest fsync"),
    ("src/db.rs", "            self.fs.sync_dir(&self.dir)?;\n            Ok(())\n        })();", "            Ok(())\n        })();",
     "dir fsync after compaction outputs"),
    ("src/table.rs", "        self.offset += FOOTER_SIZE as u64;\n        self.file.sync()?;", "        self.offset += FOOTER_SIZE as u64;",
     "SSTable fsync"),
]

ok = True
for path, old, new, name in MUTATIONS:
    src = open(path).read()
    if src.count(old) != 1:
        print(f"{name:40s} -> pattern not found, update this script")
        ok = False
        continue
    open(path, "w").write(src.replace(old, new))
    try:
        r = subprocess.run(["cargo", "test", "--test", "crash"], capture_output=True, text=True)
        failed = re.findall(r"^test (\S+) \.\.\. FAILED", r.stdout + r.stderr, re.M)
        print(f"remove {name:36s} -> " + (f"CAUGHT ({len(failed)} tests fail)" if failed else "NOT CAUGHT"))
        ok &= bool(failed)
    finally:
        open(path, "w").write(src)
sys.exit(0 if ok else 1)
