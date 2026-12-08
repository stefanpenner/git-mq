#!/usr/bin/env python3
"""Generate spacious, typographically balanced light and dark flow SVGs for git-mq."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "docs"
OUT_DIR.mkdir(parents=True, exist_ok=True)

THEMES = {
    "light": {
        "bg": "#ffffff",
        "card_bg": "#f6f8fa",
        "card_border": "#d0d7de",
        "inner_bg": "#ffffff",
        "runner_bg": "#f0f7ff",
        "runner_border": "#0969da",
        "pass_bg": "#ecfdf3",
        "pass_border": "#1a7f37",
        "pass_text": "#116329",
        "fail_bg": "#fff1f0",
        "fail_border": "#cf222e",
        "fail_text": "#a40e26",
        "warn_bg": "#fffbeb",
        "warn_border": "#bf8700",
        "warn_text": "#7d4e00",
        "ink": "#1f2328",
        "muted": "#656d76",
        "edge": "#8c959f",
        "pill_bg": "#eaeef2",
        "pill_text": "#1f2328",
        "accent": "#0969da",
    },
    "dark": {
        "bg": "#0d1117",
        "card_bg": "#161b22",
        "card_border": "#30363d",
        "inner_bg": "#0d1117",
        "runner_bg": "#0e223d",
        "runner_border": "#58a6ff",
        "pass_bg": "#0f291a",
        "pass_border": "#3fb950",
        "pass_text": "#56d364",
        "fail_bg": "#2d1317",
        "fail_border": "#f85149",
        "fail_text": "#ff7b72",
        "warn_bg": "#291e08",
        "warn_border": "#d29922",
        "warn_text": "#e3b341",
        "ink": "#e6edf3",
        "muted": "#8b949e",
        "edge": "#6e7681",
        "pill_bg": "#21262d",
        "pill_text": "#e6edf3",
        "accent": "#58a6ff",
    },
}


def render_svg(t):
    return f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1060 420" width="1060" height="420" role="img" aria-label="git-mq local workflow: parallel or stacked agent worktrees submit into a local Git refs queue, verified in speculative batches on one warm worktree; passing batches push green origin/main and clean worktrees, failures auto-bisect into small error cards claimed by agents">
  <defs>
    <style>
      .sans {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif; }}
      .mono {{ font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace; }}
      .eyebrow {{ font-size: 11px; font-weight: 600; letter-spacing: 0.09em; text-transform: uppercase; fill: {t["muted"]}; }}
      .h2 {{ font-size: 16px; font-weight: 650; letter-spacing: -0.015em; fill: {t["ink"]}; }}
      .body {{ font-size: 12.5px; font-weight: 400; fill: {t["muted"]}; }}
      .code {{ font-size: 12.5px; font-weight: 600; fill: {t["ink"]}; }}
      .code-sm {{ font-size: 11.5px; font-weight: 500; fill: {t["muted"]}; }}
      .pill {{ font-size: 12px; font-weight: 600; fill: {t["pill_text"]}; }}
      .edge {{ font-size: 12px; font-weight: 500; fill: {t["muted"]}; }}
    </style>
    <marker id="arrow" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 1 1.5 L 8.5 5 L 1 8.5 z" fill="{t["edge"]}"/>
    </marker>
    <marker id="arrow-pass" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 1 1.5 L 8.5 5 L 1 8.5 z" fill="{t["pass_border"]}"/>
    </marker>
    <marker id="arrow-fail" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 1 1.5 L 8.5 5 L 1 8.5 z" fill="{t["fail_border"]}"/>
    </marker>
    <marker id="arrow-warn" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">
      <path d="M 1 1.5 L 8.5 5 L 1 8.5 z" fill="{t["warn_border"]}"/>
    </marker>
  </defs>

  <!-- Outer frame -->
  <rect x="0.5" y="0.5" width="1059" height="419" rx="14" fill="{t["bg"]}" stroke="{t["card_border"]}"/>

  <!-- Column eyebrows -->
  <text x="134" y="40" text-anchor="middle" class="sans eyebrow">1. Agent Worktrees</text>
  <text x="394" y="40" text-anchor="middle" class="sans eyebrow">2. Local Queue</text>
  <text x="656" y="40" text-anchor="middle" class="sans eyebrow">3. Warm Runner</text>
  <text x="920" y="40" text-anchor="middle" class="sans eyebrow">4. Outcome</text>

  <!-- 1. Agent Worktrees -->
  <rect x="34" y="58" width="200" height="202" rx="12" fill="{t["card_bg"]}" stroke="{t["card_border"]}"/>

  <rect x="52" y="76" width="164" height="38" rx="8" fill="{t["inner_bg"]}" stroke="{t["card_border"]}"/>
  <text x="66" y="100" class="mono code">auth</text>
  <text x="202" y="100" text-anchor="end" class="sans body">root</text>

  <line x1="134" y1="114" x2="134" y2="128" stroke="{t["edge"]}" stroke-width="1.4" marker-end="url(#arrow)"/>

  <rect x="52" y="132" width="164" height="38" rx="8" fill="{t["inner_bg"]}" stroke="{t["card_border"]}"/>
  <text x="66" y="156" class="mono code">api</text>
  <text x="202" y="156" text-anchor="end" class="mono code-sm">--from auth</text>

  <line x1="134" y1="170" x2="134" y2="184" stroke="{t["edge"]}" stroke-width="1.4" marker-end="url(#arrow)"/>

  <rect x="52" y="188" width="164" height="38" rx="8" fill="{t["inner_bg"]}" stroke="{t["card_border"]}"/>
  <text x="66" y="212" class="mono code">ui</text>
  <text x="202" y="212" text-anchor="end" class="mono code-sm">--from api</text>

  <text x="134" y="247" text-anchor="middle" class="sans body">parallel or stacked</text>

  <!-- Edge: Worktrees -> Local Queue -->
  <line x1="234" y1="150" x2="306" y2="150" stroke="{t["edge"]}" stroke-width="1.8" marker-end="url(#arrow)"/>
  <rect x="242" y="116" width="58" height="22" rx="6" fill="{t["pill_bg"]}"/>
  <text x="271" y="131" text-anchor="middle" class="mono" style="font-size:11.5px;font-weight:600;fill:{t["pill_text"]};">submit</text>
  <text x="271" y="170" text-anchor="middle" class="sans edge">~50 ms</text>

  <!-- 2. Local Queue -->
  <rect x="310" y="92" width="168" height="116" rx="12" fill="{t["card_bg"]}" stroke="{t["card_border"]}"/>
  <text x="394" y="126" text-anchor="middle" class="sans h2">Git Refs Queue</text>
  <rect x="328" y="140" width="132" height="26" rx="6" fill="{t["pill_bg"]}"/>
  <text x="394" y="157" text-anchor="middle" class="mono pill">refs/mq/queue/*</text>
  <text x="394" y="190" text-anchor="middle" class="sans body">$0 · offline · ordered</text>

  <!-- Edge: Local Queue -> Warm Runner -->
  <line x1="478" y1="150" x2="536" y2="150" stroke="{t["edge"]}" stroke-width="1.8" marker-end="url(#arrow)"/>
  <text x="507" y="139" text-anchor="middle" class="mono edge">drain</text>

  <!-- 3. Warm Runner -->
  <rect x="540" y="80" width="232" height="140" rx="12" fill="{t["runner_bg"]}" stroke="{t["runner_border"]}" stroke-width="1.6"/>
  <text x="656" y="114" text-anchor="middle" class="sans h2">1 Warm Worktree</text>
  <text x="656" y="140" text-anchor="middle" class="sans body">Speculative batch: 4–16+ branches</text>
  <text x="656" y="161" text-anchor="middle" class="sans body">Local gates, Bazel RBE, or Buck2</text>
  <rect x="572" y="178" width="168" height="26" rx="13" fill="{t["bg"]}" stroke="{t["runner_border"]}"/>
  <text x="656" y="195" text-anchor="middle" class="mono" style="font-size:12px;font-weight:600;fill:{t["accent"]};">2–90 s (&lt;2 s warm)</text>

  <!-- 4a. PASS -> origin/main -->
  <path d="M 772 118 L 818 118" fill="none" stroke="{t["pass_border"]}" stroke-width="1.9" marker-end="url(#arrow-pass)"/>
  <text x="795" y="107" text-anchor="middle" class="sans" style="font-size:12px;font-weight:600;fill:{t["pass_text"]};">pass</text>

  <rect x="822" y="66" width="204" height="104" rx="12" fill="{t["pass_bg"]}" stroke="{t["pass_border"]}" stroke-width="1.5"/>
  <text x="924" y="100" text-anchor="middle" class="mono" style="font-size:15.5px;font-weight:700;fill:{t["pass_text"]};">origin/main</text>
  <text x="924" y="126" text-anchor="middle" class="sans" style="font-size:12.5px;fill:{t["pass_text"]};">1 atomic push (verified)</text>
  <text x="924" y="147" text-anchor="middle" class="sans" style="font-size:12.5px;fill:{t["pass_text"]};">+ clean up worktrees</text>

  <!-- 4b. FAIL -> Auto-Bisect -->
  <path d="M 772 184 L 796 184 Q 804 184 804 192 L 804 228 Q 804 236 812 236 L 818 236" fill="none" stroke="{t["fail_border"]}" stroke-width="1.9" marker-end="url(#arrow-fail)"/>
  <text x="792" y="174" text-anchor="middle" class="sans" style="font-size:12px;font-weight:600;fill:{t["fail_text"]};">fail</text>

  <rect x="822" y="190" width="204" height="92" rx="12" fill="{t["fail_bg"]}" stroke="{t["fail_border"]}" stroke-width="1.5"/>
  <text x="924" y="222" text-anchor="middle" class="sans" style="font-size:15px;font-weight:650;fill:{t["fail_text"]};">Auto-Bisect</text>
  <text x="924" y="245" text-anchor="middle" class="sans" style="font-size:12.5px;fill:{t["fail_text"]};">land good siblings,</text>
  <text x="924" y="264" text-anchor="middle" class="sans" style="font-size:12.5px;fill:{t["fail_text"]};">isolate bad commit</text>

  <!-- Error Card (bottom center, generous spacing) -->
  <path d="M 924 282 L 924 334 Q 924 344 914 344 L 716 344" fill="none" stroke="{t["warn_border"]}" stroke-width="1.8" marker-end="url(#arrow-warn)"/>

  <rect x="444" y="302" width="268" height="84" rx="12" fill="{t["warn_bg"]}" stroke="{t["warn_border"]}" stroke-width="1.5"/>
  <text x="578" y="331" text-anchor="middle" class="sans" style="font-size:15px;font-weight:650;fill:{t["warn_text"]};">Error Card</text>
  <text x="578" y="353" text-anchor="middle" class="mono" style="font-size:12.5px;font-weight:600;fill:{t["warn_text"]};">git mq claim --next</text>
  <text x="578" y="373" text-anchor="middle" class="sans" style="font-size:11.5px;fill:{t["warn_text"]};">gate · repro · tail · agent session</text>

  <!-- Loop back from Error Card -> Queue -->
  <path d="M 444 344 L 404 344 Q 394 344 394 334 L 394 214" fill="none" stroke="{t["warn_border"]}" stroke-width="1.8" stroke-dasharray="6 4" marker-end="url(#arrow-warn)"/>
  <text x="380" y="286" text-anchor="end" class="mono edge">fix &amp; --replaces</text>
</svg>
"""


def main():
    for name, theme in THEMES.items():
        path = OUT_DIR / f"flow-{name}.svg"
        path.write_text(render_svg(theme))
        print(f"wrote {path} ({path.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
