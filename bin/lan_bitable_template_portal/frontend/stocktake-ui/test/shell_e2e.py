"""Exercise both real shells through a loopback-only FastAPI + fixture stocktake engine."""
import argparse
import base64
import hashlib
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
from urllib.parse import parse_qs, urlencode, urlsplit

from playwright.sync_api import expect, sync_playwright
from shell_fixture import FixtureAuth, fixture

API = "/api/inventory-management/stocktake/"
MONTH = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m")
PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAGAAAABACAIAAABqVuVZAAAAmUlEQVR4nO3QMQHAIADAMJgM5KEH0VMANZC8/TrXPoO779EwqBkUDAoGBYOCQcGgYFAwKBgUDAoGBYOCQcGgYFAwKBgUDAoGBYOCQcGgYFAwKBgUDAoGBYOCQcGgYFAwKBgUDAoGBYOCQcGgYFAwKBgUDAoGBYOCQcGgYFAwKBgUDAoGBYOCQcGgYFAwKBgUDAoGBYOCQePtB90iAYiUEyQPAAAAAElFTkSuQmCC")


def read(page, origin, action, **params):
    res = page.request.get(origin + API + action, params=params, timeout=60000)
    assert res.ok, (action, res.status, res.text()[:200])
    return res.json() if res.body() else None


def card_links(origin, sample, review, principal):
    # Invoke the release's card builder in memory. No messenger or scheduler.
    module = Path(__file__).resolve().parents[4] / "inventory_stocktake_engine/runtime/dist/server/modules/inventory-management/inventory-stocktake-reminder.model.js"
    source = """
const {buildStocktakeReminderCard}=require(process.argv[1]);
const {sheet,origin,principal}=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
const link=s=>buildStocktakeReminderCard(s,'initial',principal,new URL(origin)).elements.find(e=>e.tag==='action').actions[0].url;
console.log(JSON.stringify([link(sheet),link({...sheet,status:'completed',lines:sheet.lines.map(l=>({...l,status:'confirmed'}))})]));
"""
    args = {"sheet": {**sample, "review": review}, "origin": origin, "principal": principal}
    return json.loads(subprocess.check_output(["node", "-e", source, str(module)], input=json.dumps(args).encode()))


def check_grants(browser, origin, mode, building, report, output):
    matrix = {"reader":{"read","export"}, "both":{"read","export"}, "view":{"read"},
              "only-action":set(), "only-manage":{"read","create","update","confirm","delete"},
              "managed-view":{"read","create","update","confirm","delete"}}
    matrix.update({a:{"read",a} for a in ("export","create","update","confirm","delete")})
    legacy=mode=="legacy"
    for actor, actions in matrix.items():
        page=browser.new_page(viewport={"width":1440,"height":960})
        try:
            page.route("**/*",lambda r:r.continue_() if r.request.url.startswith((origin+"/","blob:","data:")) else r.abort())
            page.context.add_cookies([{"name":"fixture_actor","value":actor,"url":origin}])
            page.goto(origin+("/?frontend=legacy&entry=special" if legacy else "/?view=functions"))
            menu=page.locator(".home-shell" if legacy else ".v2-functions")
            expect(menu).to_be_visible()
            entry=menu.get_by_role("button", name="选择盘点与预警" if legacy else "盘点与核盘", exact=True)
            if actions:
                expect(entry).to_be_enabled()
            elif legacy:
                expect(entry).to_have_count(0)
            else:
                expect(entry).to_be_disabled()
            link=origin+"/stocktake?"+urlencode({"month":MONTH,"building":building,"scope":"focus","filter":"pending"})
            page.goto(link+("&frontend=legacy" if legacy else ""))
            if not actions:
                expect(page.get_by_text("没有该功能权限", exact=True)).to_be_visible()
                assert not page.locator(".stocktake-host").count()
            else:
                session=read(page,origin,"session")
                assert set(session["actions"])==actions
                row=page.locator("article.stocktake-photo-row").first
                expect(row).to_be_visible()
                def visible_if(button, action):
                    expect(button).to_have_count(int(action in actions))
                    if action in actions:
                        expect(button).to_be_visible()
                visible_if(page.get_by_role("button",name="导出"+building+"全部记录"),"export")
                visible_if(page.get_by_role("button",name="生成本月清单"),"create")
                visible_if(row.get_by_role("button",name="拍照",exact=True),"update")
                visible_if(row.get_by_role("button",name="暂存",exact=True),"update")
                visible_if(row.get_by_role("button",name="确认",exact=True),"confirm")
                visible_if(page.get_by_role("button",name="完成本楼盘点",exact=True),"confirm")
                if actor=="export":
                    with page.expect_download() as download:
                        page.get_by_role("button",name="导出"+building+"全部记录").click()
                    assert download.value.path().read_bytes().startswith(b"PK")
                    assert building in download.value.suggested_filename
                if actor=="view":
                    page.screenshot(path=output/(mode+"-read-only.png"))
                page.get_by_role("button",name="库存核盘",exact=True).click()
                # Confirmed rows are outside the card's pending filter until the tab switch.
                expect(page.locator("article.stocktake-row:not(.stocktake-photo-row)").first).to_be_visible()
                # This building's bulk job completed the sheet. Only undo can apply here.
                expect(page.get_by_role("button",name="一键确认",exact=True)).to_have_count(0)
                visible_if(page.get_by_role("button",name="一键撤销",exact=True),"delete")
                assert not page.locator(".stocktake-evidence").count()
                other = "B楼" if building=="A楼" else "A楼"
                page.locator(".stocktake-building-nav button").filter(has_text=other).click()
                expect(page.locator(".stocktake-list-title")).to_contain_text(other+"库存核盘清单")
                visible_if(page.get_by_role("button",name="一键确认",exact=True),"confirm")
            report[actor]=sorted(actions)
        finally:
            page.close()


def run(browser, origin, output, mode, report, auth, engine):
    building = "A楼" if mode == "v2" else "B楼"
    legacy = "&frontend=legacy" if mode == "legacy" else ""
    ctx = browser.new_context(viewport={"width": 1440, "height": 960}, timezone_id="Asia/Shanghai")
    ctx.route("**/*", lambda r: r.continue_() if r.request.url.startswith((origin + "/", "blob:", "data:")) else r.abort())
    page = ctx.new_page()
    page.set_default_timeout(18000)
    errors = []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    responses = []
    page.on("response", lambda res: responses.append([res.request.method, res.url.split(API)[1], res.status])
            if API in res.url else None)
    button = lambda name: page.get_by_role("button", name=name, exact=True)
    params = {"month": MONTH, "building": building}
    sheet = lambda scope: read(page, origin, "sheet", scope=scope, **params)
    def goto(scope, target_building=building):
        page.goto(origin + "/stocktake?" + urlencode({**params, "building": target_building, "scope": scope, "filter": "pending"}) + legacy)
    def selected(scope, target=building):
        expect(button("库存核盘" if scope == "review" else "重点抽盘")).to_have_attribute("aria-current", "page")
        expect(page.locator(".stocktake-building-nav button").filter(has_text=target)).to_have_attribute("aria-pressed", "true")
    try:
        if mode == "legacy":
            page.goto(origin + "/?frontend=legacy&entry=special")
            button("选择盘点与预警").click()
        else:
            page.goto(origin + "/?view=functions")
            page.locator('.directory-link[data-nav-entry="inventory_stocktake"]').click()
        expect(page.get_by_role("heading", name="重点抽盘清单")).to_be_visible(timeout=90000)
        title=page.get_by_role("heading",name="重点抽盘",exact=True)
        assert title.evaluate("(el) => getComputedStyle(el).color === getComputedStyle(el.closest('header')).color")
        if mode == "v2":
            button("生成本月清单").click()
            page.locator("article.stocktake-row").first.wait_for(timeout=90000)
        sample, review = sheet("sample"), sheet("review")
        links = card_links(origin, sample, review, read(page, origin, "session")["principal"])
        for link, scope in zip(links, ("focus", "review")):
            assert parse_qs(urlsplit(link).query) == {k: [v] for k,v in {**params,"scope":scope,"filter":"pending"}.items()}
            page.goto(link + legacy)
            selected(scope)
            expect(button("待盘")).to_have_attribute("aria-pressed","true")
            expect(page.locator("article.stocktake-row")).to_have_count(len((sample if scope == "focus" else review)["lines"]))
        report["cards"] = [urlsplit(link).path + "?" + urlsplit(link).query for link in links]

        button("重点抽盘").click()
        row = page.locator(".stocktake-photo-row").first
        amount = row.get_by_role("textbox",name=re.compile("实际数量$"))
        amount.fill("7")
        button("库存核盘").click()
        expect(page.locator("article.stocktake-row").first.get_by_role("textbox",name=re.compile("实际数量$"))).to_have_value("")
        assert page.locator('.stocktake-evidence,input[capture]').count() == 0
        page.go_back()
        expect(amount).to_have_value("7")
        other = "B楼" if building == "A楼" else "A楼"
        page.locator(".stocktake-building-nav button").filter(has_text=other).click()
        selected("focus",other)
        other_line=read(page,origin,"sheet",month=MONTH,building=other,scope="sample")["lines"][0]
        expect(row.get_by_role("textbox",name=other_line["inventory"]["name"]+"实际数量")).to_have_value(
            "" if other_line["actualQuantity"] is None else str(other_line["actualQuantity"]))
        page.locator(".stocktake-building-nav button").filter(has_text=building).click()
        expect(amount).to_have_value("7")
        button("盘点月份上个月").click()
        expect(page.get_by_label("盘点月份", exact=True)).not_to_have_value(MONTH)
        expect(button("生成本月清单")).to_have_count(0)
        button("盘点月份下个月").click()
        page.reload()
        expect(amount).to_have_value("7")
        row.get_by_role("textbox",name=re.compile("差异说明$")).fill("隔离盘点差异")
        preceding_version = sheet("sample")["lines"][0]["version"]

        def interrupt_saved_reply(route):
            saved_reply = route.fetch()
            assert saved_reply.ok, saved_reply.text()
            route.fulfill(status=503, json={"message": "隔离测试：保存回执中断"})

        page.route("**"+API+"draft", interrupt_saved_reply, times=1)
        with page.expect_response(lambda r: r.request.method=="POST" and r.url.endswith(API+"draft") and r.status==503):
            row.get_by_role("button",name="暂存",exact=True).click()
        expect(row.get_by_text("草稿已保存", exact=True)).to_be_visible()
        saved_line = sheet("sample")["lines"][0]
        assert saved_line["actualQuantity"] == 7 and saved_line["version"] == preceding_version + 1
        assert sum(method == "POST" and path == "draft" for method, path, _ in responses) == 1
        report["lost_draft_receipt_reconciled"] = True

        colleague=browser.new_context()
        try:
            colleague.add_cookies([{"name":"fixture_actor","value":"second_writer","url":origin}])
            for updated, expected in ((5, "5"), (7, "9")):
                original=sheet("sample")["lines"][0]
                update=colleague.request.post(origin+API+"draft",headers={"Origin":origin},data={
                    **params,"scope":"sample","recordId":original["inventory"]["recordId"],
                    "actualQuantity":updated,"note":"隔离盘点差异","confirmer":None,
                    "expectedVersion":original["version"],"clientMutationId":f"colleague-{mode}-{updated}"})
                assert update.ok,update.text()
                with page.expect_response(lambda r: r.url.startswith(origin+API+"sheet?") and r.ok):
                    button("刷新盘点状态").click()
                expect(amount).to_have_value(expected)
                if updated==5:
                    amount.fill("9")
                else:
                    expect(amount).to_be_disabled()
                    button("使用服务器最新数据").click()
                    expect(amount).to_have_value("7")
        finally:
            colleague.close()
        report["concurrent_drafts_checked"]=True

        for label, source in (("拍摄","camera"), ("选择","album")):
            with page.expect_response(lambda r:r.request.method=="POST" and r.url.endswith(API+"photo")) as upload:
                row.locator(f'input[type="file"][aria-label^="{label}"]').set_input_files(
                    {"name":source+".png","mimeType":"image/png","buffer":PNG})
            assert upload.value.ok, upload.value.text()[:200]
            assert upload.value.json()["source"] == source
        for source in ("paste","drop"):
            expect(row.get_by_role("button",name="拍照",exact=True)).to_be_enabled()
            with page.expect_response(lambda r:r.request.method=="POST" and r.url.endswith(API+"photo")) as upload:
                row.evaluate("""(element, [kind, png])=>{
                  const transfer=new DataTransfer();
                  transfer.items.add(new File([Uint8Array.from(atob(png),c=>c.charCodeAt(0))],kind+'.png',{type:'image/png'}));
                  const options={bubbles:true,cancelable:true};
                  element.dispatchEvent(kind==='paste'
                    ? new ClipboardEvent(kind,{...options,clipboardData:transfer})
                    : new DragEvent(kind,{...options,dataTransfer:transfer}));
                }""",[source,base64.b64encode(PNG).decode()])
            assert upload.value.ok and upload.value.json()["source"]==source
        row.get_by_role("button", name=re.compile("第 1 张核验照片")).click()
        image = page.get_by_role("img",name="带水印的抽盘核验照片")
        expect(image).to_be_visible()
        page.wait_for_function("document.querySelector('img[alt*=水印]')?.naturalWidth > 0")
        page.screenshot(path=output/(mode+"-photo.png"))
        page.keyboard.press("Escape")
        photo_sources=[p["source"] for p in sheet("sample")["lines"][0]["photos"]]
        assert photo_sources==["camera","album","paste","drop"]
        button("库存核盘").click()
        selected("review")
        first = page.locator("article.stocktake-row").first
        first.get_by_role("textbox",name=re.compile("实际数量$")).fill("0")
        first.get_by_role("textbox",name=re.compile("差异说明$")).fill("本次核盘实点为零")
        with page.expect_response(lambda r:r.request.method=="POST" and r.url.endswith(API+"draft") and r.ok):
            first.get_by_role("button",name="暂存",exact=True).click()
        before=sheet("review")
        button("一键确认").click()
        dialog=page.get_by_role("dialog")
        dialog.get_by_role("combobox").fill("STK1")
        page.get_by_role("option",name=re.compile("盘点测试员工")).click()
        page.screenshot(path=output/(mode+"-bulk.png"))
        with page.expect_response(lambda r:r.url.endswith(API+"bulk-confirm")) as response:
            dialog.get_by_role("button",name=f"确认这 {len(before['lines'])} 项").click()
        assert response.value.status==202
        dialog.get_by_text(re.compile("库存核盘已确认")).wait_for()
        dialog.get_by_role("button",name="关闭").click()
        confirmed=sheet("review")
        assert all(l["status"]=="confirmed" for l in confirmed["lines"])
        by_id={l["inventory"]["recordId"]:l for l in confirmed["lines"]}
        for line in before["lines"]:
            expected=line["actualQuantity"] if line["actualQuantity"] is not None else line["inventory"]["quantity"]
            assert by_id[line["inventory"]["recordId"]]["actualQuantity"]==expected
        report["permissions"]={}
        check_grants(browser,origin,mode,building,report["permissions"],output)
        ledger=engine.mount_copy(mode)
        ledger_digest=hashlib.sha256(ledger.read_bytes()).hexdigest()
        page.evaluate("window.dispatchEvent(new Event('focus'))")
        notice=page.get_by_text("历史盘点只读，尚未核验接管",exact=True)
        expect(notice).to_be_visible(timeout=90000)
        session=read(page,origin,"session")
        assert session["mode"]=="readonly" and session["readOnlyReason"]=="unverified-ledger"
        assert set(session["actions"])=={"read","export"}
        posts_before=sum(method=="POST" for method,*_ in responses)
        expect(button("一键撤销")).to_have_count(0)
        button("重点抽盘").click()
        expect(amount).to_be_disabled()
        expect(amount).to_have_value("7")
        for name in ("生成本月清单","拍照","选照片","暂存","确认","完成本楼盘点","重试同步"):
            expect(button(name)).to_have_count(0)
        expect(page.locator('input[type="file"]')).to_have_count(0)
        expect(button("导出"+building+"全部记录")).to_be_enabled()
        page.screenshot(path=output/(mode+"-unverified-ledger.png"))
        button("库存核盘").click()
        other="B楼" if building=="A楼" else "A楼"
        page.locator(".stocktake-building-nav button").filter(has_text=other).click()
        expect(page.locator(".stocktake-list-title")).to_contain_text(other+"库存核盘清单")
        expect(button("一键确认")).to_have_count(0)
        page.locator(".stocktake-building-nav button").filter(has_text=building).click()
        assert sum(method=="POST" for method,*_ in responses)==posts_before
        assert hashlib.sha256(ledger.read_bytes()).hexdigest()==ledger_digest
        report["unverified_ledger"]={"mode":session["mode"],"actions":session["actions"],"write_requests":0,"unchanged_sha256":ledger_digest}
        engine.restore()
        page.evaluate("window.dispatchEvent(new Event('focus'))")
        expect(notice).to_have_count(0)
        button("一键撤销").click()
        dialog.get_by_role("button",name="撤销本批确认").click()
        dialog.get_by_text("已恢复待盘，飞书同步中").wait_for()
        dialog.get_by_role("button",name="关闭").click()
        undone=sheet("review")
        assert [l["actualQuantity"] for l in undone["lines"]]==[l["actualQuantity"] for l in before["lines"]]
        assert all(l["status"]=="draft" for l in undone["lines"])
        assert sheet("sample")["lines"][0]["actualQuantity"]==7
        report["readback"]={"building":building,"month":MONTH,"sample_rows":len(sample["lines"]),
            "review_rows":len(review["lines"]),"draft_quantity":7,"photo_sources":photo_sources,
            "bulk":confirmed["latestBulk"]["status"],"undo":undone["latestBulk"]["status"]}

        button("重点抽盘").click()
        widths=[]
        for width,height in ((393,852),(820,1180),(1440,960)):
            page.set_viewport_size({"width":width,"height":height})
            row.scroll_into_view_if_needed()
            expect(row.get_by_role("button", name="拍照")).to_be_visible()
            overflow=page.evaluate("document.documentElement.scrollWidth-document.documentElement.clientWidth")
            assert overflow<=1,(width,overflow)
            page.screenshot(path=output/f"{mode}-{width}.png")
            widths.append({"width":width,"overflow":overflow})
        report["screens"]=widths
        auth.overrides["writer"]=["inventory_stocktake_read"]
        page.evaluate("window.dispatchEvent(new Event('auth-account-changed'))")
        expect(amount).to_be_disabled()
        expect(page.get_by_role("button",name="导出"+building+"全部记录")).to_have_count(0)
        expect(row.get_by_role("button",name="暂存",exact=True)).to_have_count(0)
        assert read(page,origin,"session")["principal"]["accountId"]=="writer"
        report["same_account_downgrade"]=True
        goto("review","H楼")
        expect(page.get_by_role("alert").filter(has_text="无权查看链接指定的盘点楼栋")).to_be_visible()
        assert page.locator("article.stocktake-row").count()==0
        ctx.add_cookies([{"name":"fixture_actor","value":"reader","url":origin}])
        goto("review")
        expect(first.get_by_role("textbox",name=re.compile("实际数量$"))).to_be_disabled()
        assert button("一键确认").count()==0
        ctx.add_cookies([{"name":"fixture_actor","value":"none","url":origin}])
        goto("focus")
        expect(page.get_by_text(re.compile("没有.*权限|尚未.*权限|当前账号.*权限")).first).to_be_visible()
        assert page.locator("article.stocktake-row").count()==0
        assert not errors,errors
        report["passed"]=True
    except Exception:
        page.screenshot(path=output/(mode+"-failure.png"))
        print(page.locator("body").inner_text()[-2800:], flush=True)
        raise
    finally:
        engine.restore()
        auth.overrides.pop("writer",None)
        report["requests"]=responses
        report["page_errors"]=errors
        ctx.close()


if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("site", type=Path)
    parser.add_argument("output", type=Path)
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=True)
    bundle=Path(__file__).resolve().parents[1]/"bundle/stocktake.mjs"
    result={"tested_at":datetime.now().astimezone().isoformat(),"mode":"fixture",
            "bundle_sha256":hashlib.sha256(bundle.read_bytes()).hexdigest()}
    try:
        auth=FixtureAuth()
        with fixture(args.site,auth=auth) as (origin,engine),sync_playwright() as driver:
            browser=driver.chromium.launch(channel=os.environ.get("PLAYWRIGHT_CHANNEL", "msedge"),headless=True)
            for mode in ("v2","legacy"):
                result[mode]={}
                run(browser,origin,args.output,mode,result[mode],auth,engine)
                print(mode+" full shell passed",flush=True)
            browser.close()
    finally:
        (args.output/"shell-e2e.json").write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding="utf-8")
