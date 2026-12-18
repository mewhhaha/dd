"""Summarize paired storage.py samples and draw one metric per SVG."""
import argparse
import json
import math
from pathlib import Path

from plot_readme import chart

LABELS = {"plain": "No storage", "hot": "KV · 32 B", "large": "KV · 8 KiB",
          "alternating": "KV pair · two shards", "same-shard": "KV pair · same shard", "memory": "Memory · 32 B"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--out", type=Path, default=Path("out/storage-charts"))
    parser.add_argument("--reference", choices=("native", "before"), default="native")
    args = parser.parse_args()
    result = json.loads(args.input.read_text())
    data = result["medians"]
    ref = args.reference
    if ref not in result["binaries"]:
        parser.error("Use storage.py --before to collect a second standalone build")
    target = "after" if ref == "before" else "goose"
    colors = {ref: "#FF623D", target: "#176BFF"}
    if target == "after":
        data.update({k.replace("goose ", "after "): v for k, v in data.items() if k.startswith("goose ")})
    rows = [(label, data, case) for case, label in LABELS.items() if f"goose {case}" in data]
    args.out.mkdir(exist_ok=True, parents=True)
    for metric, title in [("p50_us", "Median HTTP latency"), ("p99_us", "p99 HTTP latency"),
                          ("cpu_us", "Server CPU per request")]:
        values = [data[f"{name} {case}"][metric] for _, _, case in rows for name in colors]
        scale = 10 ** math.floor(math.log10(max(values)/5))
        step = math.ceil(max(values)/(5*scale)*2)*scale/2
        chart(args.out / f"storage-{ref}-{metric}.svg", f"{title} (µs)", rows, metric, step, colors)
    for label, _, case in rows:
        a, b = data[f"{ref} {case}"], data[f"goose {case}"]
        change = "  ".join(f"{key} {100*(b[key]/a[key]-1):+.1f}%" for key in ("p50_us", "p99_us", "cpu_us"))
        print(f"{label}  {change}  selects {a['kv_selects']} → {b['kv_selects']}  "
              f"KV bytes {a['kv_reply_bytes']} → {b['kv_reply_bytes']}")


if __name__ == "__main__":
    main()
