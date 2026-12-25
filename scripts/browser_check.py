"""Clicks through the pages like a person would, on a computer and on a phone.

  python -m http.server 8000 -d docs &
  python scripts/browser_check.py http://localhost:8000/
  FILM=docs/media/basket-clock.webp python scripts/browser_check.py http://localhost:8000/
"""

import io
import os
import sys

from playwright.sync_api import sync_playwright

base = sys.argv[1].rstrip("/") + "/"


def look(page, width):
    wrong = []
    page.on("pageerror", lambda e: wrong.append(str(e)))
    page.goto(base)
    page.wait_for_selector("#days button")
    assert page.inner_text("#many") == "5,000"
    page.click("text=Day 0")
    assert page.inner_text("#many") == "1,015"
    page.click("text=All week")
    box = page.locator("#melon").bounding_box()
    page.mouse.move(box["x"] + box["width"] * .52, box["y"] + box["height"] * .3)
    assert page.inner_text("#many") == "33", "the first hour after midnight"
    page.click("text=Yogurt")
    assert "2,172 items of yogurt" in page.inner_text("#said")
    assert page.locator("#runs li").count() == 5 and page.locator("#miss li").count() == 3
    assert page.evaluate("document.documentElement.scrollWidth") <= width
    page.goto(base + "christmas/")
    page.wait_for_timeout(300)
    assert page.evaluate("document.documentElement.scrollWidth") <= width
    assert not wrong, wrong


def film(browser, path):
    from PIL import Image
    frames, page = [], browser.new_page(viewport={"width": 1180, "height": 700})

    def shoot(n, wait=60):
        for _ in range(n):
            frames.append(Image.open(io.BytesIO(page.screenshot(type="jpeg", quality=92))).convert("RGB").resize((920, 546)))
            page.wait_for_timeout(wait)
    page.goto(base)
    page.wait_for_selector("#days button")
    shoot(26)
    page.wait_for_timeout(600)
    shoot(1)
    box = page.locator("#melon").bounding_box()
    for x, y in ((.62, .2), (.8, .5), (.7, .75), (.45, .8), (.25, .62)):
        page.mouse.move(box["x"] + box["width"] * x, box["y"] + box["height"] * y)
        shoot(3)
    page.mouse.move(20, 20)
    for d in ("Day 0", "Day 3", "Day 6"):
        page.click(f"text={d}")
        shoot(5)
    page.click("text=All week")
    shoot(2)
    frames[0].save(path, save_all=True, append_images=frames[1:], duration=[130] * (len(frames) - 1) + [2000], loop=0, quality=58, method=5)
    print(path, os.path.getsize(path) // 1024, "KB", len(frames), "frames")


with sync_playwright() as p:
    browser = p.chromium.launch()
    for width, height in ((1280, 900), (390, 844)):
        look(browser.new_page(viewport={"width": width, "height": height}), width)
        print(f"{width} wide: fine")
    if os.environ.get("FILM"):
        film(browser, os.environ["FILM"])
    browser.close()
