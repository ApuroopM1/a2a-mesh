# patch_cel.py — V1 close-out: add CEL rules. Spacing-tolerant (regex-based).
import io, os, re

PATH = os.path.join("SRC", "Application", "policy_service.py")
with io.open(PATH, "r", encoding="utf-8") as f:
    content = f.read()

if "RuleType.cel" in content:
    print("Already present — no change made."); raise SystemExit(0)

changes = 0

# 1. celpy import — after the pydantic import line (tolerant)
c2, n = re.subn(r"(from pydantic import BaseModel, Field)",
                r"\1\n\nimport celpy  # CEL expression evaluation (V1 CEL-lite)",
                content, count=1)
if n: content, changes = c2, changes+1

# 2. enum: add cel after the value_in_set enum member (any spacing around =)
c2, n = re.subn(r'(value_in_set\s*=\s*"value_in_set")',
                r'\1\n    cel = "cel"  # a CEL expression; TRUE means BLOCK',
                content, count=1)
if n: content, changes = c2, changes+1

# 3. expr field — after the message Optional field (any trailing comment)
if "expr: Optional[str]" not in content:
    c2, n = re.subn(r'(message:\s*Optional\[str\]\s*=\s*None)',
                    r'\1\n    expr: Optional[str] = None  # CEL expression string, for type=cel',
                    content, count=1)
    if n: content, changes = c2, changes+1

# 4. cel branch — after the value_in_set return line (match the escaped-quote line loosely)
branch_pat = r"(return True, rule\.message or f\"\{rule\.field\}=\\?'\{val\}\\?' not in allowed set\")"
cel_branch = r'''\1
        if rule.type == RuleType.cel:
            # Evaluate a CEL expression against the call. Convention: TRUE = BLOCK.
            env = celpy.Environment()
            ast = env.compile(rule.expr)
            prog = env.program(ast)
            activation = {
                "payload": celpy.json_to_cel(ctx.payload),
                "source": ctx.source_agent,
                "target": ctx.target_agent,
            }
            if bool(prog.evaluate(activation)):
                return True, rule.message or f"CEL matched (block): {rule.expr}"
            return False, "CEL expression passed"'''
c2, n = re.subn(branch_pat, cel_branch, content, count=1)
if n: content, changes = c2, changes+1

if changes < 4:
    print(f"ERROR: only {changes}/4 edits applied. No change written.")
    raise SystemExit(1)

with io.open(PATH, "w", encoding="utf-8") as f:
    f.write(content)
print(f"OK: CEL-lite added ({changes}/4 edits) — new rule type 'cel'.")
