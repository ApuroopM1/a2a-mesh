import io, os

PATH = os.path.join("SRC", "Application", "execution_engine.py")

with io.open(PATH, "r", encoding="utf-8") as f:
    c = f.read()

import re
if re.search(r"^ *import uuid *$", c, re.M):
    print("Already imports uuid — no change.")
    raise SystemExit(0)

# Insert 'import uuid' just before the first 'from' or 'import' line.
lines = c.splitlines(keepends=True)
insert_at = None
for i, ln in enumerate(lines):
    st = ln.lstrip()
    if st.startswith("import ") or st.startswith("from "):
        insert_at = i
        break

if insert_at is None:
    print("ERROR: no import block found.")
    raise SystemExit(1)

lines.insert(insert_at, "import uuid\n")
with io.open(PATH, "w", encoding="utf-8") as f:
    f.write("".join(lines))
print("OK: added 'import uuid' at line", insert_at + 1)
