"""Render dd-vs-workerd.svg from a run.py JSON file (dd vs workerd)."""
import argparse
import json
from pathlib import Path
from statistics import median


def esc(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def pct_delta(dd_val: float, w_val: float, higher_better: bool = False) -> str:
    if higher_better:
        pct = round((dd_val - w_val) / w_val * 100)
        return f"+{pct}%" if pct >= 0 else f"{pct}%"
    pct = round((dd_val - w_val) / w_val * 100)
    return f"{pct}%" if pct <= 0 else f"+{pct}%"


def pill(x_right: float, y: float, label: str, positive: bool = True) -> str:
    width = max(44.0, len(label) * 6.4 + 14.0)
    x = x_right - width
    bg = "#ccfbf1" if positive else "#fef3c7"
    fg = "#0f766e" if positive else "#92400e"
    return (
        f'  <rect x="{x:.1f}" y="{y:.1f}" width="{width:.1f}" height="18" rx="9" fill="{bg}"/>\n'
        f'  <text x="{x + width / 2:.1f}" y="{y + 12.5:.1f}" text-anchor="middle" '
        f'font-size="10" font-weight="700" fill="{fg}">{esc(label)}</text>'
    )


def draw_panel(x: float, y: float, title: str, subtitle: str, rows: list, shared_max: float | None = None) -> str:
    w, h = 451.0, 142.0
    bar_x = x + 88.0
    max_bar_w = 195.0
    right_edge = x + w - 16.0
    parts = [
        f'  <rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="10" fill="#f8fafc" stroke="#e2e8f0"/>',
        f'  <text x="{x + 16:.1f}" y="{y + 24:.1f}" font-size="13" font-weight="700" fill="#0f172a">{esc(title)}</text>',
        f'  <text x="{right_edge:.1f}" y="{y + 23:.1f}" text-anchor="end" font-size="10.5" fill="#64748b">{esc(subtitle)}</text>',
        f'  <line x1="{x + 16:.1f}" y1="{y + 33:.1f}" x2="{right_edge:.1f}" y2="{y + 33:.1f}" stroke="#e2e8f0" stroke-width="1"/>',
        f'  <line x1="{bar_x:.1f}" y1="{y + 40:.1f}" x2="{bar_x:.1f}" y2="{y + 130:.1f}" stroke="#cbd5e1" stroke-width="1"/>',
    ]
    for idx, row in enumerate(rows):
        ry = y + 44.0 + idx * 50.0
        if idx > 0:
            parts.append(
                f'  <line x1="{x + 16:.1f}" y1="{ry - 8:.1f}" x2="{right_edge:.1f}" y2="{ry - 8:.1f}" '
                f'stroke="#e2e8f0" stroke-width="0.7" stroke-dasharray="3,3"/>'
            )
        scale_max = shared_max if shared_max is not None else max(row["dd"], row["w"])
        dd_w = max(4.0, row["dd"] / scale_max * max_bar_w)
        w_w = max(4.0, row["w"] / scale_max * max_bar_w)
        parts.extend([
            f'  <text x="{bar_x - 10:.1f}" y="{ry + 20:.1f}" text-anchor="end" font-size="11.5" font-weight="600" fill="#475569">{esc(row["label"])}</text>',
            f'  <rect x="{bar_x:.1f}" y="{ry:.1f}" width="{dd_w:.1f}" height="14" rx="3" fill="#0f766e"/>',
            f'  <text x="{bar_x + dd_w + 8:.1f}" y="{ry + 11:.1f}" font-size="11.5" font-weight="700" fill="#0f172a">{esc(row["dd_str"])}</text>',
            pill(right_edge, ry - 2.0, row["badge"], row.get("positive", True)),
            f'  <rect x="{bar_x:.1f}" y="{ry + 18:.1f}" width="{w_w:.1f}" height="14" rx="3" fill="#64748b" fill-opacity="0.78"/>',
            f'  <text x="{bar_x + w_w + 8:.1f}" y="{ry + 29:.1f}" font-size="11" fill="#475569">{esc(row["w_str"])}</text>',
        ])
    return "\n".join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    data = json.loads(args.results.read_text())
    rounds = data["rounds_by_runtime"]

    def med_route(rt: str, path: str, key: str) -> float:
        return median(r["routes"][path][key] for r in rounds[rt])

    def med_cpu(rt: str, path: str) -> float:
        return median(
            sum(r["routes"][path].get("cpu_us_per_request_by_thread", {}).values())
            for r in rounds[rt]
        )

    dd_t50, w_t50 = med_route("dd", "/text", "p50_us"), med_route("workerd", "/text", "p50_us")
    dd_t95, w_t95 = med_route("dd", "/text", "p95_us"), med_route("workerd", "/text", "p95_us")
    dd_j50, w_j50 = med_route("dd", "/json", "p50_us"), med_route("workerd", "/json", "p50_us")
    dd_j95, w_j95 = med_route("dd", "/json", "p95_us"), med_route("workerd", "/json", "p95_us")
    dd_trps, w_trps = med_route("dd", "/text", "rps"), med_route("workerd", "/text", "rps")
    dd_jrps, w_jrps = med_route("dd", "/json", "rps"), med_route("workerd", "/json", "rps")
    dd_tcpu, w_tcpu = med_cpu("dd", "/text"), med_cpu("workerd", "/text")
    dd_jcpu, w_jcpu = med_cpu("dd", "/json"), med_cpu("workerd", "/json")
    dd_first = median(r["first_us"] for r in rounds["dd"]) / 1000.0
    w_first = median(r["first_us"] for r in rounds["workerd"]) / 1000.0
    dd_pss = median(r["idle_pss_kib"] for r in rounds["dd"]) / 1024.0
    w_pss = median(r["idle_pss_kib"] for r in rounds["workerd"]) / 1024.0

    kpis = [
        (
            "WARM /TEXT MEDIAN",
            f"{dd_t50:.1f} µs",
            f"{w_t50 / dd_t50:.2f}× faster",
            f"vs {w_t50:.1f} µs",
        ),
        (
            "SERVER CPU · /TEXT",
            f"{dd_tcpu:.1f} µs",
            f"{pct_delta(dd_tcpu, w_tcpu)} CPU",
            f"vs {w_tcpu:.1f} µs",
        ),
        (
            "FIRST TEXT REQUEST",
            f"{dd_first:.2f} ms",
            f"{pct_delta(dd_first, w_first)} faster",
            f"vs {w_first:.2f} ms",
        ),
        (
            "IDLE MEMORY (PSS)",
            f"{dd_pss:.1f} MiB",
            f"{pct_delta(dd_pss, w_pss)} RAM",
            f"vs {w_pss:.1f} MiB",
        ),
    ]

    kpi_svg = []
    for i, (label, val, badge, sub) in enumerate(kpis):
        kx = 32.0 + i * 232.5
        bw = max(66.0, len(badge) * 6.4 + 14.0)
        bx = kx + 218.5 - 12.0 - bw
        kpi_svg.append(
            f'  <rect x="{kx:.1f}" y="88" width="218.5" height="66" rx="10" fill="#f8fafc" stroke="#e2e8f0"/>\n'
            f'  <text x="{kx + 14:.1f}" y="108" font-size="10" font-weight="700" letter-spacing="0.5" fill="#64748b">{esc(label)}</text>\n'
            f'  <text x="{kx + 14:.1f}" y="133" font-size="21" font-weight="700" fill="#0f172a">{esc(val)}</text>\n'
            f'  <rect x="{bx:.1f}" y="114" width="{bw:.1f}" height="20" rx="10" fill="#ccfbf1"/>\n'
            f'  <text x="{bx + bw / 2:.1f}" y="127.5" text-anchor="middle" font-size="10.5" font-weight="700" fill="#0f766e">{esc(badge)}</text>\n'
            f'  <text x="{kx + 14:.1f}" y="147" font-size="10.5" fill="#64748b">{esc(sub)}</text>'
        )

    lat_max = max(dd_t50, w_t50, dd_t95, w_t95, dd_j50, w_j50, dd_j95, w_j95)
    cpu_max = max(dd_tcpu, w_tcpu, dd_jcpu, w_jcpu)
    rps_max = max(dd_trps, w_trps, dd_jrps, w_jrps)

    panels = [
        draw_panel(
            32, 170, "Warm /text latency (µs)", "lower is better",
            [
                {"label": "p50", "dd": dd_t50, "w": w_t50, "dd_str": f"{dd_t50:.1f} µs", "w_str": f"{w_t50:.1f} µs", "badge": pct_delta(dd_t50, w_t50)},
                {"label": "p95", "dd": dd_t95, "w": w_t95, "dd_str": f"{dd_t95:.1f} µs", "w_str": f"{w_t95:.1f} µs", "badge": pct_delta(dd_t95, w_t95)},
            ],
            shared_max=lat_max,
        ),
        draw_panel(
            497, 170, "Warm /json latency (µs)", "lower is better",
            [
                {"label": "p50", "dd": dd_j50, "w": w_j50, "dd_str": f"{dd_j50:.1f} µs", "w_str": f"{w_j50:.1f} µs", "badge": pct_delta(dd_j50, w_j50)},
                {"label": "p95", "dd": dd_j95, "w": w_j95, "dd_str": f"{dd_j95:.1f} µs", "w_str": f"{w_j95:.1f} µs", "badge": pct_delta(dd_j95, w_j95)},
            ],
            shared_max=lat_max,
        ),
        draw_panel(
            32, 326, "Server CPU per request (µs)", "lower is better",
            [
                {"label": "/text", "dd": dd_tcpu, "w": w_tcpu, "dd_str": f"{dd_tcpu:.1f} µs", "w_str": f"{w_tcpu:.1f} µs", "badge": pct_delta(dd_tcpu, w_tcpu)},
                {"label": "/json", "dd": dd_jcpu, "w": w_jcpu, "dd_str": f"{dd_jcpu:.1f} µs", "w_str": f"{w_jcpu:.1f} µs", "badge": pct_delta(dd_jcpu, w_jcpu)},
            ],
            shared_max=cpu_max,
        ),
        draw_panel(
            497, 326, "Sequential throughput (req/s)", "higher is better",
            [
                {"label": "/text", "dd": dd_trps, "w": w_trps, "dd_str": f"{dd_trps:,.0f}", "w_str": f"{w_trps:,.0f}", "badge": pct_delta(dd_trps, w_trps, higher_better=True)},
                {"label": "/json", "dd": dd_jrps, "w": w_jrps, "dd_str": f"{dd_jrps:,.0f}", "w_str": f"{w_jrps:,.0f}", "badge": pct_delta(dd_jrps, w_jrps, higher_better=True)},
            ],
            shared_max=rps_max,
        ),
        draw_panel(
            32, 482, "Idle memory & first request", "lower is better",
            [
                {"label": "Idle PSS", "dd": dd_pss, "w": w_pss, "dd_str": f"{dd_pss:.1f} MiB", "w_str": f"{w_pss:.1f} MiB", "badge": pct_delta(dd_pss, w_pss)},
                {"label": "First req", "dd": dd_first, "w": w_first, "dd_str": f"{dd_first:.2f} ms", "w_str": f"{w_first:.2f} ms", "badge": pct_delta(dd_first, w_first)},
            ],
            shared_max=None,
        ),
        draw_panel(
            497, 482, "Binary footprint (Linux x86-64)", "lower is better",
            [
                {"label": "Runtime", "dd": 23.2, "w": 149.4, "dd_str": "23.2 MiB", "w_str": "149.4 MiB", "badge": "-84%"},
                {"label": "All-in-one", "dd": 152.6, "w": 149.4, "dd_str": "152.6 MiB", "w_str": "149.4 MiB", "badge": "+2%", "positive": False},
            ],
            shared_max=155.0,
        ),
    ]

    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="980" height="682" viewBox="0 0 980 682" role="img" aria-labelledby="title desc">
  <title id="title">dd vs workerd Benchmark Comparison</title>
  <desc id="desc">Comparison of dd (dist profile) against workerd 2026-11-27 across warm latency, server CPU, throughput, idle PSS, first request latency, and binary footprint.</desc>
  <style>
    text {{ font-family: 'DejaVu Sans', system-ui, -apple-system, sans-serif; }}
  </style>
  <rect x="0.5" y="0.5" width="979" height="681" rx="14" fill="#ffffff" stroke="#e2e8f0"/>

  <text x="32" y="38" font-size="22" font-weight="700" fill="#0f172a">dd vs workerd</text>
  <text x="32" y="58" font-size="11.5" fill="#64748b">Linux x86-64 · Ryzen 7 7800X3D · 8 rotated rounds · 400 HTTP/1.1 req/route · taskset -c 4-7 · Dec 6, 2026</text>
  <rect x="572" y="21" width="12" height="12" rx="3" fill="#0f766e"/>
  <text x="590" y="31" font-size="11.5" font-weight="600" fill="#0f172a">dd (dist, Scriptw + wtime)</text>
  <rect x="786" y="21" width="12" height="12" rx="3" fill="#64748b"/>
  <text x="804" y="31" font-size="11.5" font-weight="600" fill="#475569">workerd 2026-11-27</text>
  <line x1="32" y1="74" x2="948" y2="74" stroke="#e2e8f0" stroke-width="1"/>
{chr(10).join(kpi_svg)}
{chr(10).join(panels)}
  <text x="32" y="646" font-size="10.5" fill="#64748b">Measured with benchmarks/worker-http/run.py (dist profile, default settings, auto-precompiled JS, 1 MiB initial GC heap, pooled isolate executors).</text>
  <text x="32" y="663" font-size="10.5" fill="#64748b">Runtime-only dist-small binary is 23.2 MiB (+ 63 MiB companion assets); all-in-one dist dd_server (with bundled compiler + bootstrap) is 152.6 MiB.</text>
</svg>
"""
    args.output.write_text(svg)


if __name__ == "__main__":
    main()
