import io, os, re

APP = "SRC/Application"
NAMES = ("create_execution", "register_plan", "register_compensations")

eng = io.open(os.path.join(APP, "execution_engine.py"), encoding="utf-8").read()

print("=== execution_engine.py import lines ===")
for l in eng.splitlines():
    if l.strip().startswith(("import ", "from ")):
        print(" " + l)

print("\n=== how execution_engine.py references the 3 names ===")
for i, l in enumerate(eng.splitlines(), 1):
    if any(n in l for n in NAMES):
        print("  %d: %s" % (i, l.strip()))

print("\n=== where the 3 names are DEFINED across SRC/Application ===")
for fn in sorted(os.listdir(APP)):
    if not fn.endswith(".py"):
        continue
    try:
        src = io.open(os.path.join(APP, fn), encoding="utf-8").read()
    except Exception:
        continue
    for i, l in enumerate(src.splitlines(), 1):
        if re.match(r"\s*def (create_execution|register_plan|register_compensations)\b", l):
            print("  %s:%d  %s" % (fn, i, l.strip()))
