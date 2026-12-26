"""Automated Playwright E2E sanity check & demo recorder for OpsPilot (LangGraph).

Usage:
    uv run --with playwright python -u scripts/record_demo.py --url http://localhost:3001
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

REPO_ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = REPO_ROOT / "docs" / "demo"


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify & record OpsPilot live UI demo")
    parser.add_argument("--url", default=os.environ.get("OPSPILOT_DEMO_URL", "http://localhost:3001"))
    parser.add_argument("--skip-video", action="store_true")
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    tmp_video_dir = OUT_DIR / "_video_tmp"
    if tmp_video_dir.exists():
        shutil.rmtree(tmp_video_dir)
    tmp_video_dir.mkdir(parents=True, exist_ok=True)

    console_errors: list[str] = []
    page_errors: list[str] = []

    with sync_playwright() as p:
        browser = None
        for channel in ("chrome", "msedge", None):
            try:
                browser = (
                    p.chromium.launch(headless=True, channel=channel)
                    if channel
                    else p.chromium.launch(headless=True)
                )
                break
            except Exception:
                continue
        if browser is None:
            raise RuntimeError("Unable to launch Chromium/Chrome/Edge")

        ctx_kwargs: dict = {"viewport": {"width": 1440, "height": 900}}
        if not args.skip_video:
            ctx_kwargs["record_video_dir"] = str(tmp_video_dir)
            ctx_kwargs["record_video_size"] = {"width": 1440, "height": 900}

        context = browser.new_context(**ctx_kwargs)
        page = context.new_page()
        page.on("console", lambda m: console_errors.append(m.text) if m.type == "error" else None)
        page.on("pageerror", lambda err: page_errors.append(str(err)))

        print(f"[1/5] Opening {args.url} ...")
        page.goto(args.url, wait_until="networkidle", timeout=60_000)
        page.wait_for_timeout(800)

        # 2. Trigger Sev1 incident -> wait for HITL pause
        print("[2/5] Clicking 'Simulate Sev1 Incident' and waiting for HITL pause ...")
        page.get_by_role("button", name="Simulate Sev1 Incident").click()
        page.get_by_text("Human-in-the-Loop Approval Required").wait_for(state="visible", timeout=90_000)
        page.wait_for_timeout(1_200)
        page.screenshot(path=str(OUT_DIR / "hitl-approval.png"))

        # 3. Expand a tool-call trace to showcase JSON inspector, then approve & resume
        print("[3/5] Inspecting tool trace and clicking 'Approve & Resume' ...")
        page.get_by_text("search_logs").first.click()
        page.wait_for_timeout(900)
        page.screenshot(path=str(OUT_DIR / "queue-and-graph.png"))

        page.get_by_placeholder("Optional reviewer note (saved to audit trace)…").fill(
            "Verified rollback target v2.13.4 in staging."
        )
        page.get_by_role("button", name="Approve & Resume").click()

        # 4. Wait for resumed LangGraph run to finish + generate post-mortem
        print("[4/5] Waiting for resumed LangGraph completion & post-mortem ...")
        page.get_by_text("Generated Post-Mortem").wait_for(state="visible", timeout=90_000)
        page.wait_for_timeout(1_200)
        page.screenshot(path=str(OUT_DIR / "postmortem-traces.png"))

        # 5. Also verify low-severity conditional auto-approve branch
        print("[5/5] Triggering low-severity alert (auto-approve branch) ...")
        page.get_by_role("button", name="Simulate Low-Sev Alert").click()
        page.get_by_text("auto_approved").first.wait_for(state="visible", timeout=60_000)
        page.wait_for_timeout(1_000)

        video = page.video
        context.close()
        browser.close()

        if video is not None and not args.skip_video:
            target = OUT_DIR / "opspilot-demo.webm"
            shutil.move(str(video.path()), str(target))
            print(f"Saved video: {target} ({target.stat().st_size:,} bytes)")

    if tmp_video_dir.exists():
        shutil.rmtree(tmp_video_dir)

    print(f"Console errors: {len(console_errors)} | Page errors: {len(page_errors)}")
    if console_errors:
        print("Console errors:", console_errors, file=sys.stderr)
    if page_errors:
        print("Page errors:", page_errors, file=sys.stderr)
    return 0 if (not console_errors and not page_errors) else 1


if __name__ == "__main__":
    raise SystemExit(main())
