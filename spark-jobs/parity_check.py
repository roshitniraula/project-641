#!/usr/bin/env python3
"""Compare two scorers' --dump-json files (CONTRACTS §6 parity rule).

    python spark-jobs/parity_check.py data/parity_spark.json data/parity_pandas.json

Hard requirements (exit 1 if either fails): the same windows_scored, the same set of
(market_id, window_start) keys, and every feature within 1e-6. The overlap of the top 20
flagged windows depends on k-means initialisation and is printed as information only.
Standard library only, so it runs in the Python and the Spark image.
"""

import json
import sys

TOLERANCE = 1e-6
TOP = 20


def load(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def main(argv):
    if len(argv) != 2:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    a, b = (load(p) for p in argv)
    print("windows_scored: {}={}  {}={}".format(argv[0], a["windows_scored"], argv[1], b["windows_scored"]))
    ok = a["windows_scored"] == b["windows_scored"]

    def keyed(doc):
        return {(r["market_id"], r["window_start"]): r for r in doc["features"]}

    fa, fb = keyed(a), keyed(b)
    if set(fa) != set(fb):
        print("window keys differ: {} only in A, {} only in B".format(len(set(fa) - set(fb)), len(set(fb) - set(fa))))
        ok = False
    names = [k for k in next(iter(fa.values()), {}) if k not in ("market_id", "window_start")]
    worst, where = 0.0, None
    for key in set(fa) & set(fb):
        for name in names:
            d = abs(float(fa[key][name]) - float(fb[key][name]))
            if d > worst:
                worst, where = d, (key, name)
    print("max abs feature difference: {:.3g}{}".format(worst, "  at {} {}".format(*where) if where else ""))
    ok = ok and worst < TOLERANCE

    def top(doc):
        return {(r["market_id"], r["window_start"]) for r in doc["flagged"][:TOP]}

    ta, tb = top(a), top(b)
    print("top-{} flagged overlap: {}/{} (information only; target >= 14)".format(
        TOP, len(ta & tb), min(TOP, max(len(ta), len(tb)))))
    print("flagged: {}={}  {}={}".format(argv[0], len(a["flagged"]), argv[1], len(b["flagged"])))
    print("PARITY OK" if ok else "PARITY FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
