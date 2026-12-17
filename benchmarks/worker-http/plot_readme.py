"""Regenerate the README charts from the recorded paired runs."""
from html import escape
import json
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


def main():
    edge = medians("aot-edge")
    frameworks = medians("aot-framework")
    workloads = [
        ("Route a URL", edge, "scriptw /products/42"),
        ("Filter 128 JSON rows", edge, "scriptw /json"),
        ("Read a hot KV key", edge, "scriptw /read"),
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
    for group, rows, cold, warm, memory in [
        ("edge", workloads, 26, 0.5, 16),
        ("framework", pages, 45, 8, 30),
    ]:
        chart(output / f"{group}-cold.svg", "Cold start (ms)", rows, "restart_ms", cold)
        chart(output / f"{group}-warm.svg", "Warm request latency (ms)", rows, "warm_p50_us", warm)
        chart(output / f"{group}-memory.svg", "Server memory (MiB)", rows, "pss_mib", memory)


if __name__ == "__main__":
    main()
