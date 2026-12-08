"""Check live-output UI against local static assets with isolated API fixtures."""
import json
from playwright.sync_api import sync_playwright, expect


def main():
    fixture = {"id": "output-fixture", "machine": "worker-gpu-host", "state": "running", "priority": 0,
               "created": 1, "spec": {"name": "Output fixture", "profile": "background"}, "log": "first line"}
    snapshot = {"paused": False, "jobs": [fixture], "machines": [], "events": [], "profiles": {}}
    requests = []
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        page = browser.new_page()
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        def respond(route):
            request = route.request
            requests.append((request.method, request.url))
            assert request.method == "GET", "Viewer attempted a mutation"
            body = snapshot if request.url.endswith("/state") else fixture
            route.fulfill(status=200, content_type="application/json", body=json.dumps(body))
        page.route("**/api/**", respond)
        page.goto("http://127.0.0.1:8787")
        page.locator("#token").fill("isolated-browser-test")
        page.locator("#login-form button").click()
        page.get_by_role("button", name="View live output").click()
        expect(page.locator("#output-body")).to_have_text("first line")
        fixture["log"] = "first line\n<img src=x onerror=alert(1)>\nsecond line"
        expect(page.locator("#output-body")).to_contain_text("second line", timeout=7000)
        assert page.locator("#output-body img").count() == 0
        page.locator("#output-follow").uncheck()
        fixture["log"] += "\nthird line"
        expect(page.locator("#output-body")).to_contain_text("third line", timeout=7000)
        expect(page.locator("#output-follow")).not_to_be_checked()
        page.keyboard.press("Escape")
        expect(page.locator("#output-dialog")).not_to_be_visible()
        count = sum(url.endswith("/jobs/output-fixture") for _, url in requests)
        page.wait_for_timeout(2400)
        assert sum(url.endswith("/jobs/output-fixture") for _, url in requests) == count
        assert fixture["state"] == "running"
        fixture["state"] = "succeeded"
        page.get_by_role("button", name="All jobs").click()
        page.get_by_role("button", name="View live output").click()
        expect(page.locator("#output-status")).to_have_text("succeeded - Final output")
        count = sum(url.endswith("/jobs/output-fixture") for _, url in requests)
        page.wait_for_timeout(2400)
        assert sum(url.endswith("/jobs/output-fixture") for _, url in requests) == count
        page.set_viewport_size({"width": 390, "height": 844})
        box = page.locator("#output-dialog").bounding_box()
        assert box["x"] >= 0 and box["x"] + box["width"] <= 391
        page.get_by_role("button", name="Close").filter(visible=True).click()
        assert not errors, errors
        browser.close()
    print("Live-output browser checks passed; all API calls were isolated GET fixtures, with no real jobs submitted.")


if __name__ == "__main__":
    main()
