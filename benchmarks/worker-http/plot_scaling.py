"""Render scaling.svg from scaling-results.json (baseline 8f14807 vs current)."""
import argparse
import json
from pathlib import Path


def esc(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def pct_lower_better(cur: float, base: float) -> tuple[str, bool]:
    pct = round((cur - base) / base * 100)
    return (f"+{pct}%" if pct > 0 else f"{pct}%", pct <= 2)


def pill(x_right: float, y: float, label: str, positive: bool = True) -> str:
    width = max(48.0, len(label) * 6.4 + 14.0)
    x = x_right - width
    bg = "#ccfbf1" if positive else "#fef3c7"
    fg = "#0f766e" if positive else "#92400e"
    return (
        f'  <rect x="{x:.1f}" y="{y:.1f}" width="{width:.1f}" height="18" rx="9" fill="{bg}"/>\n'
        f'  <text x="{x + width / 2:.1f}" y="{y + 12.5:.1f}" text-anchor="middle" '
        f'font-size="10" font-weight="700" fill="{fg}">{esc(label)}</text>'
    )


def draw_panel(x: float, y: float, h: float, title: str, subtitle: str, rows: list, shared_max: float | None = None) -> str:
    w = 451.0
    bar_x = x + 106.0
    max_bar_w = 174.0
    right_edge = x + w - 16.0
    row_step = 48.0
    parts = [
        f'  <rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="10" fill="#f8fafc" stroke="#e2e8f0"/>',
        f'  <text x="{x + 16:.1f}" y="{y + 24:.1f}" font-size="13" font-weight="700" fill="#0f172a">{esc(title)}</text>',
        f'  <text x="{right_edge:.1f}" y="{y + 23:.1f}" text-anchor="end" font-size="10.5" fill="#64748b">{esc(subtitle)}</text>',
        f'  <line x1="{x + 16:.1f}" y1="{y + 33:.1f}" x2="{right_edge:.1f}" y2="{y + 33:.1f}" stroke="#e2e8f0" stroke-width="1"/>',
        f'  <line x1="{bar_x:.1f}" y1="{y + 40:.1f}" x2="{bar_x:.1f}" y2="{y + h - 12:.1f}" stroke="#cbd5e1" stroke-width="1"/>',
    ]
    for idx, row in enumerate(rows):
        ry = y + 44.0 + idx * row_step
        if idx > 0:
            parts.append(
                f'  <line x1="{x + 16:.1f}" y1="{ry - 8:.1f}" x2="{right_edge:.1f}" y2="{ry - 8:.1f}" '
                f'stroke="#e2e8f0" stroke-width="0.7" stroke-dasharray="3,3"/>'
            )
        scale_max = shared_max if shared_max is not None else max(row["cur"], row["base"])
        cur_w = max(4.0, row["cur"] / scale_max * max_bar_w)
        base_w = max(4.0, row["base"] / scale_max * max_bar_w)
        parts.extend([
            f'  <text x="{bar_x - 10:.1f}" y="{ry + 19:.1f}" text-anchor="end" font-size="11" font-weight="600" fill="#475569">{esc(row["label"])}</text>',
            f'  <rect x="{bar_x:.1f}" y="{ry:.1f}" width="{cur_w:.1f}" height="13" rx="3" fill="#0f766e"/>',
            f'  <text x="{bar_x + cur_w + 7:.1f}" y="{ry + 10.5:.1f}" font-size="11" font-weight="700" fill="#0f172a">{esc(row["cur_str"])}</text>',
            pill(right_edge, ry - 2.0, row["badge"], row.get("positive", True)),
            f'  <rect x="{bar_x:.1f}" y="{ry + 17:.1f}" width="{base_w:.1f}" height="13" rx="3" fill="#64748b" fill-opacity="0.78"/>',
            f'  <text x="{bar_x + base_w + 7:.1f}" y="{ry + 27.5:.1f}" font-size="10.5" fill="#475569">{esc(row["base_str"])}</text>',
        ])
    return "\n".join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    data = json.loads(args.results.read_text())
    b = data["medians"]["baseline"]
    c = data["medians"]["current"]

    svc_c8_ratio = c["svc_binding_c8"]["rps"] / b["svc_binding_c8"]["rps"]
    svc_c8_badge = (
        f"{svc_c8_ratio:.1f}× RPS"
        if svc_c8_ratio >= 1.5
        else f"+{round((svc_c8_ratio - 1.0) * 100)}% RPS"
    )
    deploy_pct = round(
        (c["multi_default"]["deploy_ms"] - b["multi_default"]["deploy_ms"])
        / b["multi_default"]["deploy_ms"]
        * 100
    )

    kpis = [
        (
            "48 WORKERS (DEFAULT, C=8)",
            f"{c['multi_default']['churn']['rps'] / 1000:.1f}k /s",
            f"{c['multi_default']['churn']['rps'] / b['multi_default']['churn']['rps']:.1f}× RPS",
            f"vs {b['multi_default']['churn']['rps'] / 1000:.1f}k /s · {c['multi_default']['threads']:.0f} threads",
        ),
        (
            "POST /ECHO MEDIAN",
            f"{c['post_echo_seq']['p50_us']:.0f} µs",
            f"{b['post_echo_seq']['p50_us'] / c['post_echo_seq']['p50_us']:.1f}× faster",
            f"vs {b['post_echo_seq']['p50_us']:.0f} µs · {c['post_echo_seq']['rps'] / 1000:.1f}k req/s",
        ),
        (
            "SERVICE BINDING (C=8)",
            f"{c['svc_binding_c8']['rps'] / 1000:.1f}k /s",
            svc_c8_badge,
            f"p50 {c['svc_binding_c8']['p50_us']:,.0f} vs {b['svc_binding_c8']['p50_us']:,.0f} µs",
        ),
        (
            "48-WORKER RESTORE BOOT",
            f"{c['multi_default']['restore_boot_ms']:.0f} ms",
            f"{b['multi_default']['restore_boot_ms'] / c['multi_default']['restore_boot_ms']:.1f}× faster",
            f"vs {b['multi_default']['restore_boot_ms']:.0f} ms · deploy {deploy_pct}%",
        ),
    ]

    kpi_svg = []
    for i, (label, val, badge, sub) in enumerate(kpis):
        kx = 32.0 + i * 232.5
        bw = max(68.0, len(badge) * 6.4 + 14.0)
        bx = kx + 218.5 - 12.0 - bw
        kpi_svg.append(
            f'  <rect x="{kx:.1f}" y="88" width="218.5" height="66" rx="10" fill="#f8fafc" stroke="#e2e8f0"/>\n'
            f'  <text x="{kx + 14:.1f}" y="108" font-size="9.5" font-weight="700" letter-spacing="0.4" fill="#64748b">{esc(label)}</text>\n'
            f'  <text x="{kx + 14:.1f}" y="133" font-size="21" font-weight="700" fill="#0f172a">{esc(val)}</text>\n'
            f'  <rect x="{bx:.1f}" y="114" width="{bw:.1f}" height="20" rx="10" fill="#ccfbf1"/>\n'
            f'  <text x="{bx + bw / 2:.1f}" y="127.5" text-anchor="middle" font-size="10.5" font-weight="700" fill="#0f766e">{esc(badge)}</text>\n'
            f'  <text x="{kx + 14:.1f}" y="147" font-size="10" fill="#64748b">{esc(sub)}</text>'
        )

    panels = [
        draw_panel(
            32, 170, 188, "POST & service binding · median (µs)", "lower is better",
            [
                {
                    "label": "POST seq",
                    "cur": c["post_echo_seq"]["p50_us"],
                    "base": b["post_echo_seq"]["p50_us"],
                    "cur_str": f"{c['post_echo_seq']['p50_us']:.0f} µs",
                    "base_str": f"{b['post_echo_seq']['p50_us']:.0f} µs",
                    "badge": f"{b['post_echo_seq']['p50_us'] / c['post_echo_seq']['p50_us']:.1f}×",
                },
                {
                    "label": "Svc seq",
                    "cur": c["svc_binding_seq"]["p50_us"],
                    "base": b["svc_binding_seq"]["p50_us"],
                    "cur_str": f"{c['svc_binding_seq']['p50_us']:.0f} µs",
                    "base_str": f"{b['svc_binding_seq']['p50_us']:.0f} µs",
                    "badge": f"{b['svc_binding_seq']['p50_us'] / c['svc_binding_seq']['p50_us']:.1f}×",
                },
                {
                    "label": "Svc c=8",
                    "cur": c["svc_binding_c8"]["p50_us"],
                    "base": b["svc_binding_c8"]["p50_us"],
                    "cur_str": f"{c['svc_binding_c8']['p50_us']:,.0f} µs",
                    "base_str": f"{b['svc_binding_c8']['p50_us']:,.0f} µs",
                    "badge": f"{b['svc_binding_c8']['p50_us'] / c['svc_binding_c8']['p50_us']:.1f}×",
                },
            ],
            shared_max=b["svc_binding_c8"]["p50_us"],
        ),
        draw_panel(
            497, 170, 188, "Concurrency & density throughput (req/s)", "higher is better",
            [
                {
                    "label": "48w c=8",
                    "cur": c["multi_default"]["churn"]["rps"],
                    "base": b["multi_default"]["churn"]["rps"],
                    "cur_str": f"{c['multi_default']['churn']['rps']:,.0f}",
                    "base_str": f"{b['multi_default']['churn']['rps']:,.0f}",
                    "badge": f"{c['multi_default']['churn']['rps'] / b['multi_default']['churn']['rps']:.1f}×",
                },
                {
                    "label": "Heavy cap=2",
                    "cur": c["heavy_init_churn_cap2"]["rps"],
                    "base": b["heavy_init_churn_cap2"]["rps"],
                    "cur_str": f"{c['heavy_init_churn_cap2']['rps']:,.0f}",
                    "base_str": f"{b['heavy_init_churn_cap2']['rps']:,.0f}",
                    "badge": f"{c['heavy_init_churn_cap2']['rps'] / b['heavy_init_churn_cap2']['rps']:.1f}×",
                },
                {
                    "label": "I/O 1-iso",
                    "cur": c["io_c32_1iso"]["rps"],
                    "base": b["io_c32_1iso"]["rps"],
                    "cur_str": f"{c['io_c32_1iso']['rps']:,.0f}",
                    "base_str": f"{b['io_c32_1iso']['rps']:,.0f}",
                    "badge": f"{c['io_c32_1iso']['rps'] / b['io_c32_1iso']['rps']:.1f}×",
                },
            ],
            shared_max=None,
        ),
        draw_panel(
            32, 372, 188, "48-worker deploy & restart restore (ms)", "lower is better",
            [
                {
                    "label": "Deploy (def)",
                    "cur": c["multi_default"]["deploy_ms"],
                    "base": b["multi_default"]["deploy_ms"],
                    "cur_str": f"{c['multi_default']['deploy_ms']:.0f} ms",
                    "base_str": f"{b['multi_default']['deploy_ms']:.0f} ms",
                    "badge": pct_lower_better(c["multi_default"]["deploy_ms"], b["multi_default"]["deploy_ms"])[0],
                    "positive": pct_lower_better(c["multi_default"]["deploy_ms"], b["multi_default"]["deploy_ms"])[1],
                },
                {
                    "label": "Deploy cap=8",
                    "cur": c["multi_cap8"]["deploy_ms"],
                    "base": b["multi_cap8"]["deploy_ms"],
                    "cur_str": f"{c['multi_cap8']['deploy_ms']:.0f} ms",
                    "base_str": f"{b['multi_cap8']['deploy_ms']:.0f} ms",
                    "badge": pct_lower_better(c["multi_cap8"]["deploy_ms"], b["multi_cap8"]["deploy_ms"])[0],
                    "positive": pct_lower_better(c["multi_cap8"]["deploy_ms"], b["multi_cap8"]["deploy_ms"])[1],
                },
                {
                    "label": "Restore boot",
                    "cur": c["multi_default"]["restore_boot_ms"],
                    "base": b["multi_default"]["restore_boot_ms"],
                    "cur_str": f"{c['multi_default']['restore_boot_ms']:.0f} ms",
                    "base_str": f"{b['multi_default']['restore_boot_ms']:.0f} ms",
                    "badge": f"{b['multi_default']['restore_boot_ms'] / c['multi_default']['restore_boot_ms']:.1f}×",
                },
            ],
            shared_max=b["multi_default"]["deploy_ms"],
        ),
        draw_panel(
            497, 372, 188, "Tail latency p99 under load (ms)", "lower is better",
            [
                {
                    "label": "48w def c=8",
                    "cur": c["multi_default"]["churn"]["p99_us"] / 1000.0,
                    "base": b["multi_default"]["churn"]["p99_us"] / 1000.0,
                    "cur_str": f"{c['multi_default']['churn']['p99_us'] / 1000.0:.2f} ms",
                    "base_str": f"{b['multi_default']['churn']['p99_us'] / 1000.0:.2f} ms",
                    "badge": pct_lower_better(c["multi_default"]["churn"]["p99_us"], b["multi_default"]["churn"]["p99_us"])[0],
                    "positive": pct_lower_better(c["multi_default"]["churn"]["p99_us"], b["multi_default"]["churn"]["p99_us"])[1],
                },
                {
                    "label": "48w cap=8",
                    "cur": c["multi_cap8"]["churn"]["p99_us"] / 1000.0,
                    "base": b["multi_cap8"]["churn"]["p99_us"] / 1000.0,
                    "cur_str": f"{c['multi_cap8']['churn']['p99_us'] / 1000.0:.2f} ms",
                    "base_str": f"{b['multi_cap8']['churn']['p99_us'] / 1000.0:.2f} ms",
                    "badge": pct_lower_better(c["multi_cap8"]["churn"]["p99_us"], b["multi_cap8"]["churn"]["p99_us"])[0],
                    "positive": pct_lower_better(c["multi_cap8"]["churn"]["p99_us"], b["multi_cap8"]["churn"]["p99_us"])[1],
                },
                {
                    "label": "Svc c=8",
                    "cur": c["svc_binding_c8"]["p99_us"] / 1000.0,
                    "base": b["svc_binding_c8"]["p99_us"] / 1000.0,
                    "cur_str": f"{c['svc_binding_c8']['p99_us'] / 1000.0:.2f} ms",
                    "base_str": f"{b['svc_binding_c8']['p99_us'] / 1000.0:.2f} ms",
                    "badge": pct_lower_better(c["svc_binding_c8"]["p99_us"], b["svc_binding_c8"]["p99_us"])[0],
                    "positive": pct_lower_better(c["svc_binding_c8"]["p99_us"], b["svc_binding_c8"]["p99_us"])[1],
                },
            ],
            shared_max=max(
                b["multi_default"]["churn"]["p99_us"],
                b["multi_cap8"]["churn"]["p99_us"],
                b["svc_binding_c8"]["p99_us"],
            ) / 1000.0,
        ),
        draw_panel(
            32, 574, 142, "Single-isolate I/O & heavy-init p50 (ms)", "lower is better",
            [
                {
                    "label": "Heavy cap=2",
                    "cur": c["heavy_init_churn_cap2"]["p50_us"] / 1000.0,
                    "base": b["heavy_init_churn_cap2"]["p50_us"] / 1000.0,
                    "cur_str": f"{c['heavy_init_churn_cap2']['p50_us'] / 1000.0:.2f} ms",
                    "base_str": f"{b['heavy_init_churn_cap2']['p50_us'] / 1000.0:.2f} ms",
                    "badge": f"{b['heavy_init_churn_cap2']['p50_us'] / c['heavy_init_churn_cap2']['p50_us']:.1f}×",
                },
                {
                    "label": "I/O c=32 1-iso",
                    "cur": c["io_c32_1iso"]["p50_us"] / 1000.0,
                    "base": b["io_c32_1iso"]["p50_us"] / 1000.0,
                    "cur_str": f"{c['io_c32_1iso']['p50_us'] / 1000.0:.1f} ms",
                    "base_str": f"{b['io_c32_1iso']['p50_us'] / 1000.0:.1f} ms",
                    "badge": f"{b['io_c32_1iso']['p50_us'] / c['io_c32_1iso']['p50_us']:.1f}×",
                },
            ],
            shared_max=None,
        ),
        draw_panel(
            497, 574, 142, "Memory density · 48 workers (cap=8)", "lower is better",
            [
                {
                    "label": "Active PSS",
                    "cur": c["multi_cap8"]["active_pss_mib"],
                    "base": b["multi_cap8"]["active_pss_mib"],
                    "cur_str": f"{c['multi_cap8']['active_pss_mib']:.1f} MiB",
                    "base_str": f"{b['multi_cap8']['active_pss_mib']:.1f} MiB",
                    "badge": pct_lower_better(c["multi_cap8"]["active_pss_mib"], b["multi_cap8"]["active_pss_mib"])[0],
                    "positive": pct_lower_better(c["multi_cap8"]["active_pss_mib"], b["multi_cap8"]["active_pss_mib"])[1],
                },
                {
                    "label": "Idle PSS",
                    "cur": c["multi_cap8"]["idle_pss_mib"],
                    "base": b["multi_cap8"]["idle_pss_mib"],
                    "cur_str": f"{c['multi_cap8']['idle_pss_mib']:.1f} MiB",
                    "base_str": f"{b['multi_cap8']['idle_pss_mib']:.1f} MiB",
                    "badge": pct_lower_better(c["multi_cap8"]["idle_pss_mib"], b["multi_cap8"]["idle_pss_mib"])[0],
                    "positive": pct_lower_better(c["multi_cap8"]["idle_pss_mib"], b["multi_cap8"]["idle_pss_mib"])[1],
                },
            ],
            shared_max=max(b["multi_cap8"]["active_pss_mib"], b["multi_cap8"]["idle_pss_mib"]),
        ),
    ]

    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="980" height="768" viewBox="0 0 980 768" role="img" aria-labelledby="title desc">
  <title id="title">dd Worker Scaling &amp; Concurrency Benchmarks</title>
  <desc id="desc">3-round rotated median comparison of current dd against baseline 8f14807 across 48-worker multi-tenant scaling, POST bodies, service bindings, heavy-init churn, I/O egress, and deploy/restore.</desc>
  <style>
    text {{ font-family: 'DejaVu Sans', system-ui, -apple-system, sans-serif; }}
  </style>
  <rect x="0.5" y="0.5" width="979" height="767" rx="14" fill="#ffffff" stroke="#e2e8f0"/>

  <text x="32" y="38" font-size="22" font-weight="700" fill="#0f172a">dd worker scaling &amp; concurrency</text>
  <text x="32" y="58" font-size="11.5" fill="#64748b">Linux x86-64 · Ryzen 7 7800X3D · 3 rotated rounds (medians) · dist vs baseline · taskset -c 4-11 · Dec 7, 2026</text>
  <rect x="596" y="21" width="12" height="12" rx="3" fill="#0f766e"/>
  <text x="614" y="31" font-size="11.5" font-weight="600" fill="#0f172a">dd (current)</text>
  <rect x="748" y="21" width="12" height="12" rx="3" fill="#64748b"/>
  <text x="766" y="31" font-size="11.5" font-weight="600" fill="#475569">dd baseline (8f14807)</text>
  <line x1="32" y1="74" x2="948" y2="74" stroke="#e2e8f0" stroke-width="1"/>
{chr(10).join(kpi_svg)}
{chr(10).join(panels)}
  <text x="32" y="736" font-size="10.5" fill="#64748b">Key changes: multiplexed isolate executors with scale-up hysteresis, packed POST + DirectPool, co-located deferred service bindings,</text>
  <text x="32" y="753" font-size="10.5" fill="#64748b">single-entry async settlement, lazy Web APIs, debounced allocator trim, idle hibernation, auto-precompiled JS, and warm heavy-init snapshots.</text>
</svg>
"""
    args.output.write_text(svg)


if __name__ == "__main__":
    main()
