#!/usr/bin/env python3
"""Generate light and dark flow SVGs for git-mq's README."""
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "docs"
OUT_DIR.mkdir(parents=True, exist_ok=True)

THEMES = {
    "light": {
        "bg": "#ffffff",
        "card_bg": "#f6f8fa",
        "card_border": "#d0d7de",
        "runner_bg": "#edf6ff",
        "runner_border": "#0969da",
        "pass_bg": "#dafbe1",
        "pass_border": "#1a7f37",
        "pass_text": "#116329",
        "fail_bg": "#ffebe9",
        "fail_border": "#cf222e",
        "fail_text": "#a40e26",
        "card_warn_bg": "#fff8c5",
        "card_warn_border": "#bf8700",
        "card_warn_text": "#7d4e00",
        "ink": "#1f2328",
        "muted": "#59636e",
        "edge": "#656d76",
        "pill_bg": "#eaeef2",
        "pill_text": "#1f2328",
        "accent": "#0969da",
    },
    "dark": {
        "bg": "#0d1117",
        "card_bg": "#161b22",
        "card_border": "#30363d",
        "runner_bg": "#0f294a",
        "runner_border": "#58a6ff",
        "pass_bg": "#0f2e1d",
        "pass_border": "#3fb950",
        "pass_text": "#56d364",
        "fail_bg": "#331418",
        "fail_border": "#f85149",
        "fail_text": "#ff7b72",
        "card_warn_bg": "#2e2208",
        "card_warn_border": "#d29922",
        "card_warn_text": "#e3b341",
        "ink": "#e6edf3",
        "muted": "#8b949e",
        "edge": "#8b949e",
        "pill_bg": "#21262d",
        "pill_text": "#e6edf3",
        "accent": "#58a6ff",
    },
}


def render_svg(t):
    return f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 920 330" width="920" height="330" role="img" aria-label="git-mq local workflow: parallel or stacked worktrees submit into a local Git refs queue, verified in speculative batches on one warm runner; passing batches push green main and clean worktrees, failures bisect into small error cards claimed by agents">
  <defs>
    <style>
      .sans {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif; }}
      .mono {{ font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace; }}
      .title {{ font-size: 14px; font-weight: 600; fill: {t["ink"]}; }}
      .sub {{ font-size: 11.5px; fill: {t["muted"]}; }}
      .code {{ font-size: 11.5px; font-weight: 500; fill: {t["ink"]}; }}
      .edge-label {{ font-size: 11px; font-weight: 500; fill: {t["muted"]}; }}
      .section {{ font-size: 10.5px; font-weight: 600; letter-spacing: 0.06em; text-transform: uppercase; fill: {t["muted"]}; }}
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
      <path d="M 1 1.5 L 8.5 5 L 1 8.5 z" fill="{t["card_warn_border"]}"/>
    </marker>
  </defs>

  <!-- Canvas -->
  <rect x="0.5" y="0.5" width="919" height="329" rx="12" fill="{t["bg"]}" stroke="{t["card_border"]}"/>

  <!-- Column headers -->
  <text x="115" y="30" text-anchor="middle" class="sans section">1. Agent Worktrees</text>
  <text x="342" y="30" text-anchor="middle" class="sans section">2. Local Queue</text>
  <text x="572" y="30" text-anchor="middle" class="sans section">3. Warm Runner</text>
  <text x="808" y="30" text-anchor="middle" class="sans section">4. Outcome</text>

  <!-- 1. Agent Worktrees (stacked + parallel) -->
  <rect x="24" y="44" width="182" height="162" rx="10" fill="{t["card_bg"]}" stroke="{t["card_border"]}"/>
  <rect x="38" y="58" width="154" height="32" rx="6" fill="{t["bg"]}" stroke="{t["card_border"]}"/>
  <text x="50" y="78" class="mono code">auth</text>
  <text x="180" y="78" text-anchor="end" class="sans sub">root</text>

  <rect x="38" y="102" width="154" height="32" rx="6" fill="{t["bg"]}" stroke="{t["card_border"]}"/>
  <text x="50" y="122" class="mono code">api</text>
  <text x="180" y="122" text-anchor="end" class="mono sub">--from auth</text>

  <rect x="38" y="146" width="154" height="32" rx="6" fill="{t["bg"]}" stroke="{t["card_border"]}"/>
  <text x="50" y="166" class="mono code">ui</text>
  <text x="180" y="166" text-anchor="end" class="mono sub">--from api</text>

  <line x1="115" y1="90" x2="115" y2="100" stroke="{t["edge"]}" stroke-width="1.3" marker-end="url(#arrow)"/>
  <line x1="115" y1="134" x2="115" y2="144" stroke="{t["edge"]}" stroke-width="1.3" marker-end="url(#arrow)"/>
  <text x="115" y="196" text-anchor="middle" class="sans sub">parallel or stacked</text>

  <!-- Edge: Worktrees -> Local Queue -->
  <line x1="206" y1="120" x2="262" y2="120" stroke="{t["edge"]}" stroke-width="1.7" marker-end="url(#arrow)"/>
  <rect x="208" y="92" width="52" height="18" rx="4" fill="{t["pill_bg"]}"/>
  <text x="234" y="105" text-anchor="middle" class="mono" style="font-size:10.5px;font-weight:600;fill:{t["pill_text"]};">submit</text>
  <text x="234" y="137" text-anchor="middle" class="sans edge-label">~50 ms</text>

  <!-- 2. Local Queue -->
  <rect x="266" y="72" width="152" height="96" rx="10" fill="{t["card_bg"]}" stroke="{t["card_border"]}"/>
  <text x="342" y="100" text-anchor="middle" class="sans title">Git Refs Queue</text>
  <rect x="280" y="111" width="124" height="23" rx="5" fill="{t["pill_bg"]}"/>
  <text x="342" y="126.5" text-anchor="middle" class="mono" style="font-size:11px;fill:{t["pill_text"]};">refs/mq/queue/*</text>
  <text x="342" y="153" text-anchor="middle" class="sans sub">$0 · offline · ordered</text>

  <!-- Edge: Local Queue -> Warm Runner -->
  <line x1="418" y1="120" x2="466" y2="120" stroke="{t["edge"]}" stroke-width="1.7" marker-end="url(#arrow)"/>
  <text x="442" y="111" text-anchor="middle" class="mono edge-label">drain</text>

  <!-- 3. Warm Runner -->
  <rect x="470" y="64" width="204" height="112" rx="10" fill="{t["runner_bg"]}" stroke="{t["runner_border"]}" stroke-width="1.6"/>
  <text x="572" y="90" text-anchor="middle" class="sans title">1 Warm Worktree</text>
  <text x="572" y="111" text-anchor="middle" class="sans sub">Speculative batch: 4–16+ branches</text>
  <text x="572" y="129" text-anchor="middle" class="sans sub">Local gates, Bazel RBE, or Buck2</text>
  <rect x="494" y="142" width="156" height="22" rx="11" fill="{t["bg"]}" stroke="{t["runner_border"]}"/>
  <text x="572" y="157" text-anchor="middle" class="mono" style="font-size:11px;font-weight:600;fill:{t["accent"]};">2–90 s (&lt;2 s warm)</text>

  <!-- 4a. PASS path -> origin/main -->
  <path d="M 674 96 L 716 96" fill="none" stroke="{t["pass_border"]}" stroke-width="1.8" marker-end="url(#arrow-pass)"/>
  <text x="695" y="88" text-anchor="middle" class="sans" style="font-size:11px;font-weight:600;fill:{t["pass_text"]};">pass</text>

  <rect x="720" y="54" width="176" height="84" rx="10" fill="{t["pass_bg"]}" stroke="{t["pass_border"]}" stroke-width="1.5"/>
  <text x="808" y="82" text-anchor="middle" class="mono" style="font-size:13.5px;font-weight:700;fill:{t["pass_text"]};">origin/main</text>
  <text x="808" y="103" text-anchor="middle" class="sans" style="font-size:11.5px;fill:{t["pass_text"]};">1 atomic push (verified)</text>
  <text x="808" y="121" text-anchor="middle" class="sans" style="font-size:11.5px;fill:{t["pass_text"]};">+ clean up worktrees</text>

  <!-- 4b. FAIL path -> Auto-Bisect -> Error Card -> Loop back -->
  <path d="M 674 148 L 698 148 Q 706 148 706 156 L 706 184 Q 706 192 714 192 L 716 192" fill="none" stroke="{t["fail_border"]}" stroke-width="1.8" marker-end="url(#arrow-fail)"/>
  <text x="691" y="140" text-anchor="middle" class="sans" style="font-size:11px;font-weight:600;fill:{t["fail_text"]};">fail</text>

  <rect x="720" y="156" width="176" height="72" rx="10" fill="{t["fail_bg"]}" stroke="{t["fail_border"]}" stroke-width="1.4"/>
  <text x="808" y="182" text-anchor="middle" class="sans" style="font-size:13px;font-weight:600;fill:{t["fail_text"]};">Auto-Bisect</text>
  <text x="808" y="200" text-anchor="middle" class="sans" style="font-size:11.5px;fill:{t["fail_text"]};">land good siblings,</text>
  <text x="808" y="216" text-anchor="middle" class="sans" style="font-size:11.5px;fill:{t["fail_text"]};">isolate bad commit</text>

  <!-- Error Card box (bottom center) -->
  <path d="M 808 228 L 808 266 Q 808 274 800 274 L 626 274" fill="none" stroke="{t["card_warn_border"]}" stroke-width="1.7" marker-end="url(#arrow-warn)"/>

  <rect x="380" y="242" width="242" height="64" rx="10" fill="{t["card_warn_bg"]}" stroke="{t["card_warn_border"]}" stroke-width="1.4"/>
  <text x="501" y="265" text-anchor="middle" class="sans" style="font-size:13px;font-weight:600;fill:{t["card_warn_text"]};">Error Card</text>
  <text x="501" y="283" text-anchor="middle" class="mono" style="font-size:11px;fill:{t["card_warn_text"]};">git mq claim --next</text>
  <text x="501" y="298" text-anchor="middle" class="sans" style="font-size:10.5px;fill:{t["card_warn_text"]};">gate · repro · tail · agent session</text>

  <!-- Loop back from Error Card -> Queue -->
  <path d="M 380 274 L 350 274 Q 342 274 342 266 L 342 172" fill="none" stroke="{t["card_warn_border"]}" stroke-width="1.7" stroke-dasharray="5 3" marker-end="url(#arrow-warn)"/>
  <text x="332" y="228" text-anchor="end" class="mono" style="font-size:11px;fill:{t["muted"]};">fix &amp; --replaces</text>
</svg>
"""


def main():
    for name, theme in THEMES.items():
        path = OUT_DIR / f"flow-{name}.svg"
        path.write_text(render_svg(theme))
        print(f"wrote {path} ({path.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
