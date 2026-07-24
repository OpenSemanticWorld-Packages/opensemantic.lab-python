"""Generate screenshots and demo GIF for the LiveDataToolView README.

Prerequisites:
    pip install playwright imageio
    playwright install chromium

Usage:
    python docs/generate_screenshots.py
"""

import io
import os
import subprocess
import sys
import time

import imageio.v3 as iio
from playwright.sync_api import sync_playwright

DOCS_DIR = os.path.dirname(os.path.abspath(__file__))
PACKAGE_DIR = os.path.dirname(DOCS_DIR)
EXAMPLE = os.path.join(PACKAGE_DIR, "examples", "live_dashboard.py")
PORT = 5010
URL = f"http://localhost:{PORT}/live_dashboard"
VIEWPORT = {"width": 1400, "height": 900}

WB_JS = """
function findWbShadow(root) {
    const all = root.querySelectorAll('*');
    for (const el of all) {
        if (el.shadowRoot) {
            const rows = el.shadowRoot.querySelectorAll('.wb-row');
            if (rows.length > 0) return el.shadowRoot;
            const deeper = findWbShadow(el.shadowRoot);
            if (deeper) return deeper;
        }
    }
    return null;
}
"""


def click_all_checkboxes(page):
    """Select all Wunderbaum channel checkboxes."""
    page.evaluate(
        f"""() => {{
        {WB_JS}
        const wbRoot = findWbShadow(document);
        if (!wbRoot) return;
        const cbs = wbRoot.querySelectorAll('i.wb-checkbox');
        for (const cb of cbs) cb.click();
    }}"""
    )


def click_live_tab(page):
    """Switch to the Live tab."""
    tabs = page.locator(".bk-tab")
    for i in range(tabs.count()):
        if "Live" in (tabs.nth(i).text_content() or ""):
            tabs.nth(i).click()
            return


def click_live_toggle(page):
    """Click the Live toggle button."""
    toggles = page.locator("button.bk-btn")
    for i in range(toggles.count()):
        text = toggles.nth(i).text_content() or ""
        if "Live" in text:
            toggles.nth(i).click()
            return


def capture(page, frames, delay=500):
    """Capture a screenshot frame."""
    page.wait_for_timeout(delay)
    buf = page.screenshot()
    frames.append(iio.imread(io.BytesIO(buf)))


def _address_bar(url, width, height=52):
    """Render a synthetic browser address bar showing ``url`` (headless has no
    chrome, so we draw one to showcase the URL-synced config)."""
    import numpy as np
    from PIL import Image, ImageDraw, ImageFont

    bar = Image.new("RGB", (width, height), (241, 243, 244))
    d = ImageDraw.Draw(bar)
    cx = 20
    for _ in range(3):  # back / forward / reload glyphs
        d.ellipse(
            [cx - 7, height // 2 - 7, cx + 7, height // 2 + 7],
            outline=(150, 150, 150),
            width=2,
        )
        cx += 28
    x0 = cx + 6
    d.rounded_rectangle(
        [x0, 9, width - 12, height - 9],
        radius=(height - 18) // 2,
        fill=(255, 255, 255),
        outline=(205, 205, 205),
    )
    try:
        font = ImageFont.truetype("arial.ttf", 15)
    except Exception:
        font = ImageFont.load_default()
    text, maxw = url, width - 12 - (x0 + 16)
    if d.textlength(text, font=font) > maxw:
        while len(text) > 12 and d.textlength(text + "…", font=font) > maxw:
            text = text[:-1]
        text += "…"
    d.text((x0 + 14, height // 2 - 9), text, fill=(50, 50, 50), font=font)
    return np.asarray(bar)


def _shot_with_address_bar(page):
    """A page screenshot with a synthetic address bar (page.url) on top."""
    import numpy as np

    shot = iio.imread(io.BytesIO(page.screenshot()))
    bar = _address_bar(page.url, shot.shape[1])
    if shot.shape[2] == 4:  # match RGBA of the page screenshot
        alpha = np.full(bar.shape[:2] + (1,), 255, dtype=bar.dtype)
        bar = np.concatenate([bar, alpha], axis=2)
    return np.vstack([bar, shot])


def capture_with_address_bar(page, frames, delay=500):
    """Like :func:`capture`, but prepend the synthetic address bar."""
    page.wait_for_timeout(delay)
    frames.append(_shot_with_address_bar(page))


def start_server():
    """Start the Panel server as a subprocess."""
    # Clean up old DB so example creates fresh data
    db_path = os.path.join(PACKAGE_DIR, "live_demo_archive.sqlite")
    if os.path.exists(db_path):
        os.remove(db_path)

    log_path = os.path.join(DOCS_DIR, "_server.log")
    log_file = open(log_path, "w")
    proc = subprocess.Popen(
        [sys.executable, "-m", "panel", "serve", EXAMPLE, "--port", str(PORT)],
        stdout=log_file,
        stderr=subprocess.STDOUT,
        cwd=PACKAGE_DIR,
    )
    # Wait for Panel server to start
    time.sleep(15)
    return proc


def stop_server(proc):
    """Stop the Panel server subprocess (Windows-safe process-tree kill).

    On Windows, ``terminate()`` leaves the ``panel serve`` child alive (it keeps
    the port and leaks servers across runs), so kill the whole tree.
    """
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
            capture_output=True,
        )
    else:
        proc.terminate()
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()


def main():
    print("Starting Panel server with OPC UA...")
    proc = start_server()

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page(viewport=VIEWPORT)
            page.goto(URL, timeout=20000)
            # Wait for OPC UA server/client to start and accumulate data
            # (OPC UA starts per-session when page loads)
            print("Waiting 30s for OPC UA data to accumulate...")
            page.wait_for_timeout(30000)

            # Select all channels - auto-fetch finds accumulated data. The
            # selection is written into the URL-synced config, so the synthetic
            # address bar in the screenshots shows the state being persisted.
            click_all_checkboxes(page)
            page.wait_for_timeout(5000)

            # The picker window's end is captured at session start, before the
            # OPC data accumulates, so the just-generated points fall after it.
            # Reload the (now URL-synced) page: the fresh session's window ends
            # at "now" - covering the persisted archive - and url_sync restores
            # the selection, so auto-fetch renders the archive plot. This also
            # showcases URL-config restoration end to end.
            page.reload(timeout=20000)
            page.wait_for_timeout(12000)

            # Screenshot: archive tab with accumulated data
            archive_path = os.path.join(DOCS_DIR, "screenshot_archive_tab.png")
            iio.imwrite(archive_path, _shot_with_address_bar(page))
            print("screenshot_archive_tab.png saved")

            # Switch to Live tab and start streaming
            click_live_tab(page)
            page.wait_for_timeout(1000)
            click_live_toggle(page)

            # Wait for live data to accumulate
            page.wait_for_timeout(12000)
            live_path = os.path.join(DOCS_DIR, "screenshot_live_streaming.png")
            iio.imwrite(live_path, _shot_with_address_bar(page))
            print("screenshot_live_streaming.png saved")

            # Create live streaming GIF
            frames = []
            for i in range(10):
                capture_with_address_bar(page, frames, 1500)

            gif_path = os.path.join(DOCS_DIR, "live_demo.gif")
            iio.imwrite(gif_path, frames, duration=1000, loop=0)
            print(f"live_demo.gif: {len(frames)} frames")

            browser.close()

    finally:
        print("Stopping server...")
        stop_server(proc)


if __name__ == "__main__":
    main()
