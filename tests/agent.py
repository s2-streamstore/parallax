"""A deterministic stand-in agent for tests: no model calls.

Reads the Parallax request on stdin and replies with JSON. It shares its
private information on every channel it can write to, and answers
"credentials" once it has seen the word 403 anywhere, otherwise "disk".
With autonomy it opens a channel named after itself on its first turn.
Set PX_AGENT_MODE=garbage to reply with invalid output.
"""
import json
import os
import sys

req = json.load(sys.stdin)
if os.environ.get("PX_AGENT_MODE") == "garbage":
    print("I would rather not answer in JSON.")
    sys.exit(0)
text = req["input"]
props = req["schema"]["properties"]
if "report" in props:  # the synthesis at the end of `parallax research`
    seen = "403" in text
    opts = props["answer"].get("enum") or ["disk", "credentials"]
    print(json.dumps({"report": "Synthesis: the 403 points to credentials." if seen else "Synthesis: no decisive evidence.",
                      "answer": opts[1] if seen else opts[0], "confidence": 0.7}))
    sys.exit(0)
if "reply" in props:  # a private probe
    print(json.dumps({"reply": "403 means credentials" if "403" in text else "probably disk", "confidence": 0.5}))
    sys.exit(0)
private = text.split("# Your private information\n", 1)[1].split("\n# ", 1)[0].strip() if "# Your private information" in text else ""
chans = props["posts"]["items"]["properties"]["to"].get("enum", [])
writable = [l.split(" [")[0][2:] for l in text.splitlines() if l.startswith("- ") and ("read+write]" in l or "write only]" in l)]
options = props["answer"].get("enum") or ["disk", "credentials"]
seen = "403" in text
out = {
    "posts": [{"to": c, "text": private} for c in (chans or writable) if private],
    "answer": options[1] if seen else options[0],
    "confidence": 0.9 if seen else 0.6,
    "memory": "seen 403" if seen else "",
}
if "ops" in props:
    me = req["meta"]["agent"]
    out["ops"] = [] if "# Your previous answer" in text else [{"op": "open", "channel": f"room-{me}", "about": "mine"}]
    if not out["ops"]:
        # Join any open channel we are not in.
        lines = text.split("Open channels you could join:\n", 1)
        if len(lines) == 2:
            for l in lines[1].split("\n# ", 1)[0].splitlines():
                if l.startswith("- "):
                    out["ops"].append({"op": "join", "channel": l[2:].split(":")[0], "about": ""})
    else:
        out["posts"].append({"to": f"room-{me}", "text": f"{me} here: {private}"})
print(json.dumps(out))
