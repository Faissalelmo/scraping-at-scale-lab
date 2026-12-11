"""Screenshot of the Grafana dashboard: python tools/grafana_shot.py out.png [from_ms to_ms]"""
import sys
from playwright.sync_api import sync_playwright

with sync_playwright() as pw:
    b = pw.chromium.launch()
    rng = f"from={sys.argv[2]}&to={sys.argv[3]}" if len(sys.argv) > 3 else "from=now-15m&to=now"
    p = b.new_page(viewport={"width": 1600, "height": 2150})
    p.goto(f"http://127.0.0.1:3000/d/scraping-lab/scraping-at-scale-lab?orgId=1&{rng}&theme=dark&refresh=&kiosk",
           wait_until="networkidle")
    p.wait_for_timeout(8000)
    p.screenshot(path=sys.argv[1])  # not full_page: Grafana scrolls inside its own container
    b.close()
