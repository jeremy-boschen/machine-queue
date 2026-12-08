"""Exercise the running HTTP, TLS, browser and MCP service with harmless jobs."""
import asyncio
import json
import ssl
import sys
import time
from pathlib import Path

import httpx
from playwright.sync_api import sync_playwright
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from machine_queue.config import DATA, ROOT, PUBLIC_URL
from machine_queue.store import Store


def main():
    token=(DATA/"admin.token").read_text().strip()
    with httpx.Client(base_url="http://127.0.0.1:8787",headers={"Authorization":"Bearer "+token},trust_env=False) as c:
        assert c.get("/api/state").status_code==200
        spec=json.loads((ROOT/"examples/demo.json").read_text())
        spec["name"]="Live verification: structured output"
        jid=c.post("/api/jobs",json=spec).raise_for_status().json()["id"]
        deadline=time.time()+45
        while time.time()<deadline:
            j=c.get("/api/jobs/"+jid).json()
            if j["state"] in {"succeeded","failed","uncertain"}:
                break
            time.sleep(1)
        assert j["state"]=="succeeded",j
        assert j["progress"]["message"]=="Complete"
        assert (DATA/"demo-result.txt").exists()
        with httpx.Client(verify=ssl.create_default_context(cafile=str(ROOT.parent/"reverse-proxy/local-ca/ca/ca.crt")),trust_env=False) as tls:
            assert tls.get(PUBLIC_URL+"/", headers={"Accept":"text/html"}).status_code==302
            assert tls.get(PUBLIC_URL+"/api/state").status_code==401
    print("HTTP execution, output artifact, structured progress and verified TLS: passed")

    with sync_playwright() as p:
        browser=p.chromium.launch(channel="msedge",headless=True)
        page=browser.new_page(viewport={"width":1440,"height":1100})
        errors=[]
        page.on("pageerror",lambda error:errors.append(str(error)))
        page.goto("http://127.0.0.1:8787")
        page.locator("#token").fill(token)
        page.get_by_role("button",name="Unlock dashboard").click()
        page.locator("#content").wait_for(state="visible")
        page.get_by_role("button",name="New job").click()
        page.locator('[name="purpose"]').fill("Verify dashboard job submission and controls")
        test_name="Dashboard verification "+str(int(time.time()))
        page.locator('[name="name"]').fill(test_name)
        page.locator('[name="profile"]').select_option("background")
        page.locator('[name="payload"]').fill(json.dumps([sys.executable,"-c","print('dashboard test')"]))
        page.locator('[name="held"]').check()
        page.get_by_role("button",name="Add to queue").click()
        row=page.locator('.job').filter(has_text=test_name)
        row.wait_for()
        row.get_by_role("button",name="↑",exact=True).click()
        page.get_by_role("button",name="Pause dispatch",exact=True).click()
        page.get_by_role("button",name="Resume dispatch",exact=True).wait_for()
        page.get_by_role("button",name="Resume dispatch",exact=True).click()
        page.once("dialog",lambda dialog:dialog.accept())
        row.get_by_role("button",name="Cancel",exact=True).click()
        page.get_by_role("button",name="All jobs",exact=True).click()
        row.get_by_role("button",name=test_name,exact=True).click()
        page.locator("#details").wait_for(state="visible")
        page.locator('[data-close="details"]').click()
        page.screenshot(path=str(DATA/"dashboard-desktop.png"),full_page=True)
        page.set_viewport_size({"width":390,"height":844})
        assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth"), "Mobile layout overflows"
        page.screenshot(path=str(DATA/"dashboard-mobile.png"),full_page=True)
        assert not errors,errors
        store=Store(DATA/"queue.sqlite3")
        code=store.pair("browser-pairing-verification","viewer")
        context=browser.new_context()
        paired=context.new_page()
        paired.goto("http://127.0.0.1:8787/#pair="+code)
        paired.locator("#content").wait_for(state="visible")
        assert not paired.evaluate("location.hash")
        device_token=paired.evaluate("localStorage.getItem('mq-device-token')")
        assert store.authenticate(device_token)["role"]=="viewer"
        with store.tx() as db:
            db.execute("DELETE FROM tokens WHERE name='browser-pairing-verification'")
        assert store.authenticate(device_token) is None
        context.close()
        browser.close()
    print("Browser login, submit, hold, reorder, pause/resume, cancel, details, desktop/mobile: passed")
    print("Browser single-use pairing, fragment removal, persistent viewer credential and revocation: passed")
    asyncio.run(mcp_smoke())


async def mcp_smoke():
    params=StdioServerParameters(command=sys.executable,args=["-m","machine_queue.cli","mcp"],cwd=str(ROOT))
    async with stdio_client(params) as (read,write):
        async with ClientSession(read,write) as session:
            await session.initialize()
            tools=await session.list_tools()
            assert {t.name for t in tools.tools}=={"queue_status","submit_job","get_job","control_job","pause_queue"}
            result=await session.call_tool("queue_status",{})
            assert not result.isError
            resources=await session.read_resource("queue://agent-guide")
            assert resources.contents
    print("Official MCP client initialization, tool discovery, status and guide resource: passed")


if __name__=="__main__":
    main()
