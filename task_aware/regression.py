"""Select reviewed offline regression cases from failure signals in a local trace."""
import argparse
from collections import Counter
import json
from pathlib import Path

from .conformance import cases
from .core import _load_json
from .evaluate import validate
from .metrics import usable_trace_event


def export_recipes():
    by_id = {case["id"]: case for case in cases("recovery")}
    return [{"op": op, "error_code": code, "case": by_id[name]} for op, code, name in (
        ("reject", "PENDING_OUTCOME_UNKNOWN", "lost_ack"),
        ("reject", "TASK_ALREADY_TERMINAL", "normal"),
        ("reject", "INVALID_ACTION_FOR_STATE", "unverified_replay"),
        ("act", "WRONG_TARGET", "wrong_target"),
        ("dry_run", "DRY_RUN_UNSUPPORTED", "preview"),
    )]


def select(events, recipes):
    """Only trusted recipes supply values to outputs. Never learn an oracle from a failure."""
    table = {}
    for recipe in recipes:
        if not isinstance(recipe, dict) or set(recipe) != {"op", "error_code", "case"}:
            raise ValueError("invalid recipe")
        key = recipe["op"], recipe["error_code"]
        if not all(isinstance(x, str) and x.strip() for x in key) or key in table:
            raise ValueError("duplicate or empty signal")
        table[key] = recipe["case"]
    validate(list(table.values()))
    hits = Counter()
    skipped = unmapped = 0
    for event in events:
        if not usable_trace_event(event):
            skipped += 1
            continue
        code = event.get("error_code")
        if not code and event["op"] == "verify" and event.get("goal_verified") is False:
            code = "VERIFY_FAILED"
        if code is None:
            continue
        if not isinstance(code, str) or not code:
            skipped += 1
            continue
        case = table.get((event["op"], code))
        if case:
            hits[case["id"]] += 1
        else:
            unmapped += 1
    selected = [case for case in table.values() if case["id"] in hits]
    return selected, dict(matches=dict(hits), unmapped=unmapped, skipped=skipped,
                          cases=len(selected), review_required=bool(unmapped or skipped))


def read_events(lines):
    for line in lines:
        try:
            yield _load_json(line.decode("utf-8"))
        except (ValueError, RecursionError):
            yield None


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--export-example", action="store_true")
    source.add_argument("--recipes", type=Path, help="trusted local recipes, reviewed and sanitized")
    parser.add_argument("--output", type=Path, help="new file for selected cases")
    args = parser.parse_args(argv)
    try:
        recipes = export_recipes() if args.export_example else json.loads(args.recipes.read_text(encoding="utf-8"))
        if not isinstance(recipes, list):
            raise ValueError("expected a recipe list")
        with args.trace.open("rb") as stream:
            selected, report = select(read_events(stream), recipes)
        if args.output and selected:
            with args.output.open("x", encoding="utf-8") as out:
                json.dump(selected, out, indent=2, allow_nan=False)
                out.write("\n")
    except (ValueError, OSError, RecursionError):
        parser.error("check the trace, approved recipes and unused output path")
    print(json.dumps(report, sort_keys=True))
    return int(report["review_required"] or not selected)


if __name__ == "__main__":
    raise SystemExit(main())
