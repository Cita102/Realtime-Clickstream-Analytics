"""Host side of the UA parity test: every distinct user_agent of the frozen export -> (browser, os, is_bot)
computed by the ground-truth parser (scripts/g1/rules.py, Windows, Python 3.12). Writes data/real/ua_parity_host.json.

Usage (from 99-project):  .venv\\Scripts\\python.exe scripts\\g4\\ua_parity_host.py
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "g1"))
from rules import EXPORT, as_spark_string, parse_ua, read_events  # noqa: E402


def main():
    uas = sorted({as_spark_string(e.get("user_agent")) or "" for e in read_events()})
    out = {ua: list(parse_ua(ua or None)) for ua in uas}
    path = EXPORT.parent / "ua_parity_host.json"
    path.write_text(json.dumps(out, ensure_ascii=False, indent=0) + "\n", encoding="utf-8")
    print(f"distinct user agents: {len(out)}; bots: {sum(v[2] for v in out.values())} -> {path.name}")


if __name__ == "__main__":
    main()
