"""Regenerate the README charts from the recorded paired runs."""
from html import escape
import json
import math
from statistics import median
from pathlib import Path

ROOT = Path(__file__).resolve().parent
COLORS = {"dd": "#176BFF", "workerd": "#FF663D"}


def medians(name):
    return json.loads((ROOT / f"{name}-results.json").read_text())["medians"]


def chart(path, title, rows, key, step, colors=COLORS):
    first, second = colors
    height = 94 + len(rows) * 58
    left, width = 206, 580
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="880" height="{height}" '
        f'viewBox="0 0 880 {height}" role="img" aria-labelledby="title description">',
        f'<title id="title">{escape(title)}</title>',
        f'<desc id="description">Lower is better. Each pair shows {first} above {second}.</desc>',
        '<rect width="100%" height="100%" rx="14" fill="#F7F9FD"/>',
        '<g font-family="Arial, Helvetica, sans-serif" fill="#14233D">',
    ]

    def text(x, y, label, size=16, weight=400, anchor="start"):
        svg.append(f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="{size}" '
                   f'font-weight="{weight}">{escape(str(label))}</text>')

    text(24, 37, title, 23, 700)
    for x, (runtime, color) in zip((646, 748), colors.items()):
        svg.append(f'<rect x="{x}" y="22" width="16" height="16" rx="4" fill="{color}"/>')
        text(x + 24, 36, runtime, 17, 700)
    for i in range(6):
        x = left + i * width // 5
        text(x, 69, f"{i * step:g}", 14, anchor="middle")
        svg.append(f'<path d="M{x} 78V{height - 16}" stroke="#D8E1EF"/>')

    for i, (name, data, case) in enumerate(rows):
        y = 87 + i * 58
        text(24, y + 23, name, 16, 600)
        for runtime, color in colors.items():
            value = data[f"{runtime} {case}"][key]
            if key in ("warm_p50_us", "cpu_us_per_request"):
                value /= 1000
                label = f"{value:.2f}" if value < 10 else f"{value:.1f}"
            elif key == "wave_ms":
                label = f"{value:.2f}"
            elif key in ("restart_ms", "bytes"):
                label = str(round(value))
            else:
                label = f"{value:.1f}"
            length = round(width * value / (5 * step), 2)
            assert 0 < length <= width, (name, key, value)
            svg.append(f'<rect x="{left}" y="{y}" width="{length}" height="15" rx="4" fill="{color}"/>')
            text(round(left + length + 9), y + 13, label, 16, 700)
            y += 20
    svg.append("</g></svg>")
    path.write_text("\n".join(svg) + "\n")


def paired_chart(path, group, title, rows, key, *, divisor=1, decimals=1):
    """Compare runtimes on one linear scale, always starting at zero."""
    values = [(name, [data[f"{runtime} {case}"][key] / divisor for runtime in COLORS])
              for name, data, case in rows]
    peak = max(max(pair) for _, pair in values)
    # Choose round ticks on each new run without clipping the tallest bar.
    unit = 10 ** math.floor(math.log10(peak / 5))
    step = next(n * unit for n in (1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10) if n * unit * 5 >= peak)

    def label(value):
        return f"{value:,.{decimals}f}"

    description = ["Lower is better."]
    for name, (dd, workerd) in values:
        description.append(f"{name} — dd {label(dd)}, workerd {label(workerd)}.")
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="880" height="336" viewBox="0 0 880 336" '
        'role="img" aria-labelledby="title description">',
        f'<title id="title">{escape(group)} · {escape(title)}</title>',
        f'<desc id="description">{escape(" ".join(description))}</desc>',
        """<style>
text { font-family: Arial, Helvetica, sans-serif; font-weight: 700; fill: #14213d }
.panel { fill: #ffffff; stroke: #dee4ee }
.grid { stroke: #e5e9f1 }
.tick { font-weight: 400; fill: #58667c }
.dd { fill: #1264ff }
.workerd { fill: #ff6424 }
.value { stroke: #ffffff; stroke-width: 5; paint-order: stroke; stroke-linejoin: round }
@media (prefers-color-scheme: dark) {
  text { fill: #f0f5ff }
  .panel { fill: #101725; stroke: #303e54 }
  .grid { stroke: #29364a }
  .tick { fill: #afbdd3 }
  .dd { fill: #5092ff }
  .workerd { fill: #ff8046 }
  .value { stroke: #101725 }
}
</style>""",
        '<rect class="panel" x=".5" y=".5" width="879" height="335" rx="14"/>',
        f'<text x="24" y="41" font-size="24">{escape(group)} · {escape(title)}</text>',
    ]
    for x, runtime in zip((662, 742), COLORS):
        svg.append(f'<circle class="{runtime}" cx="{x}" cy="34" r="8"/>')
        svg.append(f'<text x="{x + 16}" y="40" font-size="18">{runtime}</text>')

    left, right, baseline = 68, 856, 284
    for i in range(6):
        y = baseline - 40 * i
        svg.append(f'<path class="grid" d="M{left} {y}.5H{right}"/>')
        svg.append(f'<text class="tick" x="{left - 12}" y="{y + 5}" text-anchor="end" '
                   f'font-size="15">{i * step:,g}</text>')

    pitch = (right - left) / len(values)
    svg.append('<g text-anchor="middle" font-size="18">')
    for index, (name, pair) in enumerate(values):
        center = round(left + pitch * (index + 0.5))
        svg.append(f'<text x="{center}" y="315">{escape(name)}</text>')
        for x, runtime, value in zip((center - 30, center + 30), COLORS, pair):
            height = round(value / step * 40, 2)
            y = round(baseline - height, 2)
            svg.append(f'<rect class="{runtime}" x="{x - 26}" y="{y}" width="52" height="{height}" rx="4"/>')
            svg.append(f'<text class="value" x="{x}" y="{y - 9:.2f}">{label(value)}</text>')
    svg.append("</g></svg>")
    path.write_text("\n".join(svg) + "\n")


def load_rows():
    """Each operation with its rates per level, workerd's from the quicker of its two arrangements."""
    data, rows = medians("load"), []
    for operation, dd in data["dd"].items():
        levels = {"dd": [(int(n), level["requests_per_s"]) for n, level in dd.items()]}
        others = [[(int(n), level["requests_per_s"]) for n, level in data[key][operation].items()]
                  for key in data if key != "dd" and operation in data[key]]
        if others:
            levels["workerd"] = max(others, key=lambda points: max(rate for _, rate in points))
        rows.append((operation, levels))
    return rows


def ticks(peak, count):
    unit = 10 ** math.floor(math.log10(peak / count))
    return next(n * unit for n in (1, 2, 2.5, 5, 10) if n * unit * count >= peak)


def load_svg(width, height, title, description):
    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
        'role="img" aria-labelledby="title description">',
        f'<title id="title">{escape(title)}</title>',
        f'<desc id="description">{escape(" ".join(description))}</desc>',
        '<rect width="100%" height="100%" rx="14" fill="#F7F9FD"/>',
        '<g font-family="Arial, Helvetica, sans-serif" fill="#14233D">',
    ]

    def text(x, y, label, size=14, weight=400, anchor="start"):
        svg.append(f'<text x="{x:g}" y="{y:g}" text-anchor="{anchor}" font-size="{size}" '
                   f'font-weight="{weight}">{escape(str(label))}</text>')

    text(24, 37, title, 22, 700)
    for x, (runtime, color) in zip((width - 234, width - 132), COLORS.items()):
        svg.append(f'<rect x="{x}" y="22" width="16" height="16" rx="4" fill="{color}"/>')
        text(x + 24, 36, runtime, 17, 700)
    return svg, text


def load_peaks(path, rows):
    left, width, line = 250, 520, 46
    height = 90 + len(rows) * line
    step = ticks(max(rate for _, levels in rows for points in levels.values() for _, rate in points), 5)
    best = [(operation, {key: max(rate for _, rate in points) for key, points in levels.items()}) for operation, levels in rows]
    svg, text = load_svg(880, height, "Most requests per second", ["Higher is better."] + [
        f"{operation} \u2014 " + ", ".join(f"{key} {rate:,}" for key, rate in rates.items()) + "." for operation, rates in best])
    for i in range(6):
        x = left + i * width / 5
        text(x, 68, f"{i * step:,.0f}", anchor="middle")
        svg.append(f'<path d="M{x:g} 76V{height - 14}" stroke="#D8E1EF"/>')
    for i, (operation, rates) in enumerate(best):
        y = 84 + i * line
        text(24, y + (22 if len(rates) > 1 else 13), operation, 15, 600)
        for key, rate in rates.items():
            length = max(width * rate / (5 * step), 4)
            svg.append(f'<path d="M{left} {y}h{length - 4:.1f}q4 0 4 4v8q0 4 -4 4H{left}z" fill="{COLORS[key]}"/>')
            text(left + length + 8, y + 13, f"{rate:,}", 14, 700)
            y += 18
    svg.append("</g></svg>")
    path.write_text("\n".join(svg) + "\n")


def load_curves(path, rows):
    columns, cell, tall = 3, 284, 178
    height = 66 + -(-len(rows) // columns) * tall
    svg, text = load_svg(880, height, "Requests per second as connections are added",
                         ["Each panel has its own scale. Connections run from 1 to 1,024."])
    for i, (operation, levels) in enumerate(rows):
        left, top = 24 + i % columns * cell + 44, 66 + i // columns * tall + 30
        wide, high = cell - 72, 96
        step = ticks(max(rate for points in levels.values() for _, rate in points), 2)
        text(left - 44, top - 12, operation, 14, 700)
        for j in range(3):
            y = top + high - j * high / 2
            value = j * step
            text(left - 6, y + 4, f"{value / 1000:g}k" if value >= 1000 else f"{value:g}", 12, anchor="end")
            svg.append(f'<path d="M{left} {y:g}h{wide}" stroke="#D8E1EF"/>')
        for key, points in levels.items():
            spots = [(left + 6 + math.log2(n) / 10 * (wide - 12), top + high - rate / (2 * step) * high) for n, rate in points]
            svg.append(f'<path d="M{"L".join(f"{x:.1f} {y:.1f}" for x, y in spots)}" fill="none" '
                       f'stroke="{COLORS[key]}" stroke-width="2" stroke-linejoin="round"/>')
            svg.extend(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="4" fill="{COLORS[key]}" stroke="#F7F9FD" stroke-width="2"/>'
                       for x, y in spots)
        for (n, _), (x, _) in zip(points, spots):
            text(x, top + high + 18, f"{n:,}", 12, anchor="middle")
    svg.append("</g></svg>")
    path.write_text("\n".join(svg) + "\n")


def main():
    edge = medians("aot-edge")
    frameworks = medians("aot-framework")
    workloads = [
        ("URL routing", edge, "scriptw /products/42"),
        ("JSON filter", edge, "scriptw /json"),
        ("Hot KV read", edge, "scriptw /read"),
        ("Durable counter", edge, "scriptw /increment"),
        ("Hono cart", edge, "scriptw /api/cart"),
    ]
    pages = [
        ("Solid 2.0 SSR", frameworks, "solid /projects/runtime"),
        ("React Router", frameworks, "react-router /projects/runtime"),
        ("RSC document", frameworks, "react-router-rsc /projects/runtime"),
        ("RSC Flight payload", frameworks, "react-router-rsc /projects/runtime.rsc"),
    ]
    output = ROOT / "charts"
    output.mkdir(exist_ok=True)
    restoration = {}
    reference = {}
    for family in ("edge", "framework"):
        cases = json.loads((ROOT / f"restore-{family}-results.json").read_text())["cases"]
        for case, results in cases.items():
            for label, build in (("Main", "baseline"), ("New", "candidate")):
                restoration[f"{label} {case}"] = results["medians"][build]
        reference.update(medians(f"restore-{family}-workerd"))
    for name, title, data, metric, colors in (
        ("first", "Launch to first response (ms)", restoration, "first_total_ms", {"Main": "#FF663D", "New": "#176BFF"}),
        ("reopen", "Restart with existing state (ms)", restoration, "reopen_total_ms", {"Main": "#FF663D", "New": "#176BFF"}),
        ("workerd", "Launch to first response (ms)", reference, "first_total_ms", COLORS),
    ):
        step = math.ceil(max(row[metric] for row in data.values()) / 50) * 10
        chart(output / f"restore-{name}.svg", title,
              [(label, data, case) for label, _, case in workloads + pages], metric, step, colors)

    restarts = medians("restart-edge") | medians("restart-framework")
    phases = {"First": "#FF663D", "Reopen": "#176BFF"}
    measured = {f"{phase} {case}": {"restart_ms": restarts[f"dd {case}"][f"{phase.lower()}_total_ms"]}
                for _, _, case in workloads + pages for phase in phases}
    step = math.ceil(max(row["restart_ms"] for row in measured.values()) / 50) * 10
    chart(output / "restart-pair.svg", "dd launch to first response (ms)",
          [(name, measured, case) for name, _, case in workloads + pages], "restart_ms", step, phases)

    cases = {}
    for group in ("edge", "framework"):
        cases.update(json.loads((ROOT / f"schema-{group}-results.json").read_text())["cases"])
    measured = {f"{label} {case}": data["medians"][build] for case, data in cases.items()
                for label, build in (("Main", "baseline"), ("Batched", "candidate"))}
    step = math.ceil(max(row["first_http_ms"] for row in measured.values()) / 50) * 10
    chart(output / "schema-batch.svg", "First HTTP response after listen (ms)",
          [(name, measured, case) for name, _, case in workloads + pages],
          "first_http_ms", step, {"Main": "#FF663D", "Batched": "#176BFF"})

    memory = json.loads((ROOT / "memory-8-results.json").read_text())["results"]
    names = [("One object", "hot"), ("One shard", "shared"), ("Eight shards", "spread")]
    for op in ("write", "read"):
        measured = {f"{label} {key}": {"wave_ms": median(r[f"{key} {op}"]["wave_ms"] for r in memory[build])}
                    for _, key in names for label, build in (("Main", "baseline"), ("New", "candidate"))}
        step = math.ceil(max(item["wave_ms"] for item in measured.values()) * 20) / 100
        chart(output / f"memory-{op}.svg", f"Time for eight concurrent Memory {op}s (ms)",
              [(name, measured, key) for name, key in names], "wave_ms", step,
              {"Main": "#FF663D", "New": "#176BFF"})

    samples = json.loads((ROOT / "aot-reuse-results.json").read_text())["rounds"]
    cpu = "cpu_us_per_request"
    comparison = {}
    for case, values in samples.items():
        binary, route = case.split()
        label = "Before" if binary == "dd_server_before" else "After"
        comparison[f"{label} {route}"] = {cpu: median(row[cpu] for row in values)}
    chart(output / "aot-cpu.svg", "CPU per warm request (ms)", [
        ("React Router", comparison, "router"),
        ("RSC document", comparison, "rsc-html"),
        ("RSC Flight payload", comparison, "flight"),
    ], cpu, 12, {"Before": "#FF663D", "After": "#176BFF"})
    dispatch = json.loads((ROOT / "dispatch-results.json").read_text())
    pair = {"Before": "#FF663D", "After": "#176BFF"}
    measured = {f"{label} {route}": {cpu: data[label.lower()]["cpu_ms"] * 1000}
                for route, data in dispatch.items() for label in pair}
    chart(output / "dispatch-cpu.svg", "CPU per warm request (ms)", [
        ("Property and call loop", measured, "dispatch /dispatch"),
        *((name, measured, route) for name, _, route in pages),
    ], cpu, 12, pair)
    codecs = json.loads((ROOT / "codecs-results.json").read_text())
    colors = {"Native": "#FF663D", "Goose": "#176BFF"}
    measured = {f"{label} {route}": {cpu: data[label.lower()]["cpu_ms"] * 1000,
                                    "bytes": data[label.lower()]["bytes"]}
                for route, data in codecs.items() for label in colors}
    rows = [(f"{coding} · {mode}", measured, f"/{mode} {coding}")
            for coding in ("gzip", "deflate", "br", "zstd") for mode in ("buffer", "stream")]
    chart(output / "codecs-cpu.svg", "Server CPU per 64 KiB response (ms)", rows, cpu, 0.25, colors)
    chart(output / "codecs-size.svg", "Compressed response body (bytes)", rows, "bytes", 600, colors)
    for group, heading, rows in [("edge", "Edge", workloads), ("framework", "Frameworks", pages)]:
        paired_chart(output / f"{group}-cold.svg", heading, "Cold start (ms)", rows, "restart_ms")
        paired_chart(output / f"{group}-memory.svg", heading, "Server memory (MiB)", rows, "pss_mib")
    rows = load_rows()
    load_peaks(output / "load-peak.svg", rows)
    load_curves(output / "load-curves.svg", rows)
    paired_chart(output / "edge-warm.svg", "Edge", "Warm latency (µs)", workloads, "warm_p50_us", decimals=0)
    paired_chart(output / "framework-warm.svg", "Frameworks", "Warm latency (ms)", pages,
                 "warm_p50_us", divisor=1000, decimals=2)


if __name__ == "__main__":
    main()
