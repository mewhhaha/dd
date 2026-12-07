"""Render scaling-vs-workerd.svg from scaling-vs-workerd-results.json (dd dist vs workerd)."""
import argparse
import json
from pathlib import Path


def esc(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )


def pct_badge(dd_val: float, w_val: float, higher_better: bool = False) -> tuple[str, bool]:
    if higher_better:
        if dd_val >= w_val * 1.15:
            return (f"{dd_val / w_val:.2f}×", True)
        pct = round((dd_val - w_val) / w_val * 100)
        return (f"+{pct}%" if pct >= 0 else f"{pct}%", pct >= -2)
    if w_val >= dd_val * 1.15:
        return (f"{w_val / dd_val:.2f}×", True)
    pct = round((dd_val - w_val) / w_val * 100)
    return (f"{pct}%" if pct <= 0 else f"+{pct}%", pct <= 2)


def pill(x_right: float, y: float, label: str, positive: bool) -> str:
    width = max(48.0, len(label) * 6.4 + 14.0)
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
    bar_x = x + 98.0
    max_bar_w = 180.0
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
            f'  <text x="{bar_x - 10:.1f}" y="{ry + 20:.1f}" text-anchor="end" font-size="11" font-weight="600" fill="#475569">{esc(row["label"])}</text>',
            f'  <rect x="{bar_x:.1f}" y="{ry:.1f}" width="{dd_w:.1f}" height="14" rx="3" fill="#0f766e"/>',
            f'  <text x="{bar_x + dd_w + 8:.1f}" y="{ry + 11:.1f}" font-size="11" font-weight="700" fill="#0f172a">{esc(row["dd_str"])}</text>',
            pill(right_edge, ry - 2.0, row["badge"], row["positive"]),
            f'  <rect x="{bar_x:.1f}" y="{ry + 18:.1f}" width="{w_w:.1f}" height="14" rx="3" fill="#64748b" fill-opacity="0.78"/>',
            f'  <text x="{bar_x + w_w + 8:.1f}" y="{ry + 29:.1f}" font-size="10.5" fill="#475569">{esc(row["w_str"])}</text>',
        ])
    return "\n".join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    data = json.loads(args.results.read_text())
    d = data["medians"]["dd"]
    w = data["medians"]["workerd"]

    m_rps_ratio = d["multi_48_c8"]["rps"] / w["multi_48_c8"]["rps"]
    post_rps_pct = round((d["post_echo_seq"]["rps"] - w["post_echo_seq"]["rps"]) / w["post_echo_seq"]["rps"] * 100)
    post_p50_pct = round((d["post_echo_seq"]["p50_us"] - w["post_echo_seq"]["p50_us"]) / w["post_echo_seq"]["p50_us"] * 100)
    io_p95_pct = round((d["io_egress_c32"]["p95_us"] - w["io_egress_c32"]["p95_us"]) / w["io_egress_c32"]["p95_us"] * 100)
    svc_p50_pct = round((d["svc_binding_seq"]["p50_us"] - w["svc_binding_seq"]["p50_us"]) / w["svc_binding_seq"]["p50_us"] * 100)
    thread_diff = int(round(d["multi_48_c8"]["threads"] - w["multi_48_c8"]["threads"]))
    thread_badge = f"+{thread_diff}" if thread_diff > 0 else str(thread_diff)

    kpis = [
        (
            "48 WORKERS (C=8) RPS",
            f"{d['multi_48_c8']['rps'] / 1000:.2f}k /s",
            f"{m_rps_ratio:.2f}× RPS",
            f"vs {w['multi_48_c8']['rps'] / 1000:.2f}k /s",
            m_rps_ratio >= 1.0,
        ),
        (
            "POST /ECHO SEQ",
            f"{d['post_echo_seq']['p50_us']:.0f} µs",
            f"+{post_rps_pct}% RPS" if post_rps_pct >= 0 else f"{post_rps_pct}% RPS",
            f"{d['post_echo_seq']['rps'] / 1000:.2f}k vs {w['post_echo_seq']['rps'] / 1000:.2f}k /s · p50 {'+' if post_p50_pct > 0 else ''}{post_p50_pct}%",
            post_rps_pct >= 0,
        ),
        (
            "I/O EGRESS (C=32) P95",
            f"{d['io_egress_c32']['p95_us'] / 1000:.1f} ms",
            f"{io_p95_pct}% p95" if io_p95_pct <= 0 else f"+{io_p95_pct}% p95",
            f"vs {w['io_egress_c32']['p95_us'] / 1000:.1f} ms · {d['io_egress_c32']['rps']:,.0f} /s",
            io_p95_pct <= 0,
        ),
        (
            "SERVICE BINDING SEQ",
            f"{d['svc_binding_seq']['p50_us']:.0f} µs",
            f"+{svc_p50_pct}% p50" if svc_p50_pct > 0 else f"{svc_p50_pct}% p50",
            f"vs {w['svc_binding_seq']['p50_us']:.0f} µs · {d['svc_binding_seq']['rps'] / 1000:.2f}k /s",
            svc_p50_pct <= 2,
        ),
    ]

    kpi_svg = []
    for i, (label, val, badge, sub, pos) in enumerate(kpis):
        kx = 32.0 + i * 232.5
        bw = max(66.0, len(badge) * 6.4 + 14.0)
        bx = kx + 218.5 - 12.0 - bw
        bg = "#ccfbf1" if pos else "#fef3c7"
        fg = "#0f766e" if pos else "#92400e"
        kpi_svg.append(
            f'  <rect x="{kx:.1f}" y="88" width="218.5" height="66" rx="10" fill="#f8fafc" stroke="#e2e8f0"/>\n'
            f'  <text x="{kx + 14:.1f}" y="108" font-size="9.5" font-weight="700" letter-spacing="0.4" fill="#64748b">{esc(label)}</text>\n'
            f'  <text x="{kx + 14:.1f}" y="133" font-size="21" font-weight="700" fill="#0f172a">{esc(val)}</text>\n'
            f'  <rect x="{bx:.1f}" y="114" width="{bw:.1f}" height="20" rx="10" fill="{bg}"/>\n'
            f'  <text x="{bx + bw / 2:.1f}" y="127.5" text-anchor="middle" font-size="10.5" font-weight="700" fill="{fg}">{esc(badge)}</text>\n'
            f'  <text x="{kx + 14:.1f}" y="147" font-size="10" fill="#64748b">{esc(sub)}</text>'
        )

    b_m_rps, p_m_rps = pct_badge(d["multi_48_c8"]["rps"], w["multi_48_c8"]["rps"], higher_better=True)
    b_m_p50, p_m_p50 = pct_badge(d["multi_48_c8"]["p50_us"], w["multi_48_c8"]["p50_us"])
    b_m_p95, p_m_p95 = pct_badge(d["multi_48_c8"]["p95_us"], w["multi_48_c8"]["p95_us"])
    b_p_seq, p_p_seq = pct_badge(d["post_echo_seq"]["rps"], w["post_echo_seq"]["rps"], higher_better=True)
    b_p_c8, p_p_c8 = pct_badge(d["post_echo_c8"]["rps"], w["post_echo_c8"]["rps"], higher_better=True)
    b_s_seq, p_s_seq = pct_badge(d["svc_binding_seq"]["p50_us"], w["svc_binding_seq"]["p50_us"])
    b_s_c8, p_s_c8 = pct_badge(d["svc_binding_c8"]["p50_us"], w["svc_binding_c8"]["p50_us"])
    b_io_p50, p_io_p50 = pct_badge(d["io_egress_c32"]["p50_us"], w["io_egress_c32"]["p50_us"])
    b_io_rps, p_io_rps = pct_badge(d["io_egress_c32"]["rps"], w["io_egress_c32"]["rps"], higher_better=True)
    b_pss, p_pss = pct_badge(d["multi_48_c8"]["idle_pss_mib"], w["multi_48_c8"]["idle_pss_mib"])

    panels = [
        draw_panel(
            32, 170, "48 distinct workers · c=8 latency (µs)", "lower is better",
            [
                {"label": "p50", "dd": d["multi_48_c8"]["p50_us"], "w": w["multi_48_c8"]["p50_us"], "dd_str": f"{d['multi_48_c8']['p50_us']:,.0f} µs", "w_str": f"{w['multi_48_c8']['p50_us']:,.0f} µs", "badge": b_m_p50, "positive": p_m_p50},
                {"label": "p95", "dd": d["multi_48_c8"]["p95_us"], "w": w["multi_48_c8"]["p95_us"], "dd_str": f"{d['multi_48_c8']['p95_us']:,.0f} µs", "w_str": f"{w['multi_48_c8']['p95_us']:,.0f} µs", "badge": b_m_p95, "positive": p_m_p95},
            ],
            shared_max=max(d["multi_48_c8"]["p95_us"], w["multi_48_c8"]["p95_us"]),
        ),
        draw_panel(
            497, 170, "POST /echo JSON throughput (req/s)", "higher is better",
            [
                {"label": "Sequential", "dd": d["post_echo_seq"]["rps"], "w": w["post_echo_seq"]["rps"], "dd_str": f"{d['post_echo_seq']['rps']:,.0f}", "w_str": f"{w['post_echo_seq']['rps']:,.0f}", "badge": b_p_seq, "positive": p_p_seq},
                {"label": "8 clients", "dd": d["post_echo_c8"]["rps"], "w": w["post_echo_c8"]["rps"], "dd_str": f"{d['post_echo_c8']['rps']:,.0f}", "w_str": f"{w['post_echo_c8']['rps']:,.0f}", "badge": b_p_c8, "positive": p_p_c8},
            ],
            shared_max=max(d["post_echo_c8"]["rps"], w["post_echo_c8"]["rps"]),
        ),
        draw_panel(
            32, 326, "Service binding · median latency (µs)", "lower is better",
            [
                {"label": "Sequential", "dd": d["svc_binding_seq"]["p50_us"], "w": w["svc_binding_seq"]["p50_us"], "dd_str": f"{d['svc_binding_seq']['p50_us']:,.0f} µs", "w_str": f"{w['svc_binding_seq']['p50_us']:,.0f} µs", "badge": b_s_seq, "positive": p_s_seq},
                {"label": "8 clients", "dd": d["svc_binding_c8"]["p50_us"], "w": w["svc_binding_c8"]["p50_us"], "dd_str": f"{d['svc_binding_c8']['p50_us']:,.0f} µs", "w_str": f"{w['svc_binding_c8']['p50_us']:,.0f} µs", "badge": b_s_c8, "positive": p_s_c8},
            ],
            shared_max=max(d["svc_binding_c8"]["p50_us"], w["svc_binding_c8"]["p50_us"]),
        ),
        draw_panel(
            497, 326, "48-worker & I/O throughput (req/s)", "higher is better",
            [
                {"label": "48w c=8", "dd": d["multi_48_c8"]["rps"], "w": w["multi_48_c8"]["rps"], "dd_str": f"{d['multi_48_c8']['rps']:,.0f}", "w_str": f"{w['multi_48_c8']['rps']:,.0f}", "badge": b_m_rps, "positive": p_m_rps},
                {"label": "I/O c=32", "dd": d["io_egress_c32"]["rps"], "w": w["io_egress_c32"]["rps"], "dd_str": f"{d['io_egress_c32']['rps']:,.0f}", "w_str": f"{w['io_egress_c32']['rps']:,.0f}", "badge": b_io_rps, "positive": p_io_rps},
            ],
            shared_max=None,
        ),
        draw_panel(
            32, 482, "I/O egress latency · 32 clients (ms)", "lower is better",
            [
                {"label": "p50", "dd": d["io_egress_c32"]["p50_us"] / 1000.0, "w": w["io_egress_c32"]["p50_us"] / 1000.0, "dd_str": f"{d['io_egress_c32']['p50_us'] / 1000.0:.1f} ms", "w_str": f"{w['io_egress_c32']['p50_us'] / 1000.0:.1f} ms", "badge": b_io_p50, "positive": p_io_p50},
                {"label": "p95", "dd": d["io_egress_c32"]["p95_us"] / 1000.0, "w": w["io_egress_c32"]["p95_us"] / 1000.0, "dd_str": f"{d['io_egress_c32']['p95_us'] / 1000.0:.1f} ms", "w_str": f"{w['io_egress_c32']['p95_us'] / 1000.0:.1f} ms", "badge": pct_badge(d["io_egress_c32"]["p95_us"], w["io_egress_c32"]["p95_us"])[0], "positive": pct_badge(d["io_egress_c32"]["p95_us"], w["io_egress_c32"]["p95_us"])[1]},
            ],
            shared_max=max(d["io_egress_c32"]["p95_us"], w["io_egress_c32"]["p95_us"]) / 1000.0,
        ),
        draw_panel(
            497, 482, "48-worker memory & threads", "lower is better",
            [
                {"label": "48w PSS", "dd": d["multi_48_c8"]["idle_pss_mib"], "w": w["multi_48_c8"]["idle_pss_mib"], "dd_str": f"{d['multi_48_c8']['idle_pss_mib']:.0f} MiB", "w_str": f"{w['multi_48_c8']['idle_pss_mib']:.0f} MiB", "badge": b_pss, "positive": p_pss},
                {"label": "OS threads", "dd": d["multi_48_c8"]["threads"], "w": w["multi_48_c8"]["threads"], "dd_str": f"{d['multi_48_c8']['threads']:.0f} threads", "w_str": f"{w['multi_48_c8']['threads']:.0f} threads", "badge": thread_badge, "positive": thread_diff <= 0},
            ],
            shared_max=None,
        ),
    ]

    svg = f"""<svg xmlns="http://www.w3.org/2000/svg" width="980" height="682" viewBox="0 0 980 682" role="img" aria-labelledby="title desc">
  <title id="title">dd vs workerd Scaling &amp; Concurrency Comparison</title>
  <desc id="desc">3-round rotated median comparison of dd (dist) against workerd 2026-11-27 across 48-worker multi-tenant concurrency, POST JSON bodies, service bindings, and 32-client I/O egress.</desc>
  <style>
    text {{ font-family: 'DejaVu Sans', system-ui, -apple-system, sans-serif; }}
  </style>
  <rect x="0.5" y="0.5" width="979" height="681" rx="14" fill="#ffffff" stroke="#e2e8f0"/>

  <text x="32" y="38" font-size="22" font-weight="700" fill="#0f172a">dd vs workerd · scaling &amp; concurrency</text>
  <text x="32" y="58" font-size="11.5" fill="#64748b">Linux x86-64 · Ryzen 7 7800X3D · 3 rotated rounds (medians) · taskset -c 4-11 · Dec 7, 2026</text>
  <rect x="572" y="21" width="12" height="12" rx="3" fill="#0f766e"/>
  <text x="590" y="31" font-size="11.5" font-weight="600" fill="#0f172a">dd (dist, multi-core pool)</text>
  <rect x="786" y="21" width="12" height="12" rx="3" fill="#64748b"/>
  <text x="804" y="31" font-size="11.5" font-weight="600" fill="#475569">workerd 2026-11-27</text>
  <line x1="32" y1="74" x2="948" y2="74" stroke="#e2e8f0" stroke-width="1"/>
{chr(10).join(kpi_svg)}
{chr(10).join(panels)}
  <text x="32" y="646" font-size="10.5" fill="#64748b">Default settings for both runtimes: dd multiplexes 48 separate Wasmtime stores on an on-demand N:M executor pool (up to 8 threads, 1 Host-routed listener);</text>
  <text x="32" y="663" font-size="10.5" fill="#64748b">workerd runs 48 services on 48 direct sockets. After 5s idle, dd hibernates parked workers to 79.9 MiB in RAM (41.4 MiB on disk), waking in ~27–30 ms.</text>
</svg>
"""
    args.output.write_text(svg)


if __name__ == "__main__":
    main()
