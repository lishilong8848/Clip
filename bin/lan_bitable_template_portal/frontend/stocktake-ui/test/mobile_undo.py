"""Mobile regression: two professional batches, change filters, undo only the latest."""
import argparse
import hashlib
import json
import re
from pathlib import Path
from unittest.mock import patch

from mobile_scope import Auth, mixed_inventory
from shell_e2e import API, MONTH, PNG, expect, fixture, read, sync_playwright, urlencode


def run_case(page, origin, output, order, interrupt):
    params = dict(month=MONTH, building="A楼", scope="review")
    assert origin.startswith("http://127.0.0.1:")
    page.set_default_timeout(30000)
    page.route("**/*", lambda r: r.continue_() if r.request.url.startswith(
        (origin + "/", "data:", "blob:")) else r.abort())
    errors, undos = [], []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.on("request", lambda r: undos.append(r.post_data_json)
            if r.url.endswith(API+"bulk-undo") and r.method=="POST" else None)
    button = lambda label, parent=page: parent.get_by_role("button",name=label,exact=True)
    profession = page.get_by_label("盘点专业", exact=True)
    search = page.get_by_role("textbox", name="查找盘点条目")
    dialog = page.get_by_role("dialog")
    rows = page.locator("article.stocktake-row")
    undo = button("一键撤销")

    def sheet():
        return read(page, origin, "sheet", **params)

    def lines(value):
        return {line["inventory"]["recordId"]:line for line in value["lines"]}

    def photo_hashes(entry):
        hashes = {}
        for photo in entry["photos"]:
            for variant in ("original", "thumbnail"):
                response = page.request.get(origin+API+"photo", params=dict(
                    params, recordId=entry["inventory"]["recordId"], id=photo["id"], variant=variant))
                assert response.ok and response.body().startswith(b"\xff\xd8")
                hashes[photo["id"]+"/"+variant] = hashlib.sha256(response.body()).hexdigest()
        return hashes

    def employee(parent):
        field = parent.get_by_role("combobox")
        if not field.input_value():
            field.fill("STK1")
            page.get_by_role("option",name=re.compile("盘点测试员工")).tap()

    def locate(item):
        search.fill(item["sku"])
        expect(rows).to_have_count(1)
        amount = page.get_by_role("textbox",name=item["name"]+"实际数量",exact=True)
        expect(amount).to_be_visible()
        return amount, rows.get_by_role("textbox",name=re.compile("差异说明$"))

    def fill(item, amount, note):
        quantity, reason = locate(item)
        quantity.fill(str(amount))
        reason.fill(note)
        expect(reason).to_have_value(note)

    def upload(item, label):
        with page.expect_file_chooser() as picker:
            button(label,rows).tap()
        with page.expect_response(lambda r:r.request.method=="POST" and r.url.endswith(API+"photo")) as resp:
            picker.value.set_files({"name":item["sku"]+".png","mimeType":"image/png","buffer":PNG})
        assert resp.value.ok

    def check_ui(item, value, note, confirmed, photos):
        quantity, reason = locate(item)
        expect(quantity).to_have_value(str(value))
        expect(reason).to_have_value(note)
        (expect(quantity).to_be_disabled if confirmed else expect(quantity).to_be_enabled)()
        pictures = rows.locator(".stocktake-evidence-strip img")
        expect(pictures).to_have_count(photos)
        for image in pictures.all():
            image.scroll_into_view_if_needed()
            image.evaluate("el => el.decode()")
        quantity.evaluate('el => el.scrollIntoView({block:"center",behavior:"instant"})')
        assert page.evaluate("document.documentElement.scrollWidth<=innerWidth+1")

    read(page,origin,"session")
    page.goto(origin+"/stocktake?"+urlencode(dict(params,filter="all")))
    button("生成本月清单").tap(timeout=60000)
    rows.first.wait_for(timeout=60000)
    before = lines(sheet())
    assert len(before)==240 and all(l["status"]=="draft" for l in before.values())
    sample = read(page,origin,"sheet",**dict(params,scope="sample"))
    other = read(page,origin,"sheet",**dict(params,building="B楼"))
    members = {p:[i for i,l in before.items() if l["inventory"]["specialty"]==p
                  and l["inventory"]["brand"]=="筛选组"] for p in order}
    single = before[members[order[1]].pop()]["inventory"]
    retained = next(l["inventory"] for l in before.values()
                    if l["inventory"]["brand"]=="保留组" and l["inventory"]["specialty"]==order[1])
    fill(single, 28, "此前逐项确认")
    employee(rows)
    with page.expect_response(lambda r:r.url.endswith(API+"confirm")) as response:
        button("确认",rows).tap()
    assert response.value.ok
    expect(button("确认",rows)).to_have_count(0)
    prior = lines(sheet())[single["recordId"]]
    assert prior["status"]=="confirmed"
    fill(retained, 39, "不在批内的草稿")
    manual = []
    batches = []
    for index, specialty in enumerate(order):
        target = set(members[specialty])
        assert len(target)>50
        profession.select_option(label=specialty)
        first = before[members[specialty][0]]["inventory"]
        last = before[members[specialty][-1]]["inventory"]
        fill(first, 0, specialty+"实盘为零")
        upload(first,"拍照")
        with page.expect_response(lambda r:r.url.endswith(API+"draft")) as response:
            button("暂存",rows).tap()
        assert response.value.ok
        expect(rows.get_by_text("草稿已保存",exact=True)).to_be_visible()
        fill(last, 317, specialty+"手填未暂存")
        upload(last,"选择相册")
        # Both explicit saves and edits kept only in the browser must survive undo.
        expected = [(first,0,specialty+"实盘为零"),(last,317,specialty+"手填未暂存")]
        manual.append(expected)
        original = lines(sheet())
        assert original[first["recordId"]]["actualQuantity"]==0
        assert original[last["recordId"]]["actualQuantity"] is None
        for item,_,_ in expected:
            item["checkHashes"]=photo_hashes(original[item["recordId"]])
            assert len(item["checkHashes"])==2
        search.fill("筛选组")
        expect(rows).to_have_count(50)
        button("下一页").tap()
        expect(page.get_by_text(re.compile("第 2 / 2 页"))).to_be_visible()
        button("一键确认").tap()
        expect(dialog).to_contain_text(f"{len(target)} 项待确认")
        expect(dialog).to_contain_text(specialty)
        employee(dialog)
        with page.expect_response(lambda r:r.url.endswith(API+"bulk-confirm")) as response:
            button(f"确认这 {len(target)} 项",dialog).tap()
        assert response.value.ok
        body = response.value.request.post_data_json
        assert len(body["lines"])==len(target) and {l["recordId"] for l in body["lines"]}==target
        expect(dialog).to_contain_text(f"已确认 {len(target)} 项",timeout=30000)
        button("关闭",dialog).tap()
        current = sheet()
        batch = current["latestBulk"]
        assert set(batch["recordIds"])==target and batch["count"]==len(target)
        batches.append(batch)
        updated = lines(current)
        assert all(updated[key]==original[key] for key in original.keys()-target)
        assert all(updated[key]["status"]=="confirmed" for key in target)
        for item,quantity,note in expected:
            entry=updated[item["recordId"]]
            assert (entry["actualQuantity"],entry["note"])==(quantity,note)
            assert photo_hashes(entry)==item["checkHashes"]
        print("Confirmed",specialty,len(target),flush=True)

    assert batches[0]["id"]!=batches[1]["id"]
    old = dict(params, expectedVersion=current["version"],batchId=batches[0]["id"],
               clientMutationId="fixture-reject-older-undo")
    rejected = page.request.post(origin+API+"bulk-undo",headers={"Origin":origin},data=old)
    assert rejected.status==409 and sheet()==current, (rejected.status,rejected.text()[:120])
    profession.select_option(label=order[0])
    expect(undo).to_have_count(0)
    profession.select_option("all")
    # Deliberately search for a member of the FIRST batch before undo.
    button("已盘").tap()
    search.fill(manual[0][0][0]["sku"])
    expect(rows).to_have_count(1)
    undo.tap()
    expect(dialog).to_contain_text(f"{batches[1]['count']} 项")
    page.screenshot(path=output/"undo.png")
    if interrupt:
        def lose_response(route):
            response = route.fetch()
            assert response.ok, response.text()[:160]
            route.fulfill(status=503,json={"message":"隔离测试丢失撤销回执"})
        page.route("**/stocktake/bulk-undo",lose_response,times=1)
        button("撤销本批确认",dialog).tap()
        expect(dialog).to_contain_text("隔离测试丢失撤销回执")
        committed = sheet()
        assert committed["latestBulk"]["status"]=="undone"
        button("取消",dialog).tap()
        undo.tap()
    button("撤销本批确认",dialog).tap()
    expect(dialog).to_contain_text("已恢复待盘")
    button("关闭",dialog).tap()
    expect(undo).to_have_count(0)
    restored = sheet()
    assert len(undos)==(2 if interrupt else 1) and undos[0]==undos[-1]
    assert undos[0]["batchId"]==batches[1]["id"]
    assert restored["version"]==current["version"]+1
    if interrupt:
        assert restored==committed
    assert restored["latestBulk"]["id"]==batches[1]["id"] and restored["latestBulk"]["status"]=="undone"
    after=lines(restored)
    changed={key for key in after if after[key]!=updated[key]}
    assert changed==set(members[order[1]])
    assert after[single["recordId"]]==prior
    assert all(after[k]["status"]=="draft" and after[k]["version"]==updated[k]["version"]+1 for k in changed)
    assert all(after[k]["status"]=="confirmed" for k in members[order[0]])
    assert all(after[k]["actualQuantity"] is None for k in changed-{i["recordId"] for i,_,_ in manual[1]})
    assert read(page,origin,"sheet",**dict(params,scope="sample"))==sample
    assert read(page,origin,"sheet",**dict(params,building="B楼"))==other
    page.reload()
    button("全部").tap()
    expect(undo).to_have_count(0)
    for index, entries in enumerate(manual):
        for item,quantity,note in entries:
            entry=after[item["recordId"]]
            assert (entry["actualQuantity"],entry["note"])==(quantity,note)
            assert photo_hashes(entry)==item["checkHashes"]
            check_ui(item,quantity,note,index==0,1)
            page.screenshot(path=output/f"batch-{index+1}-{quantity}.png")
            button(f"查看{item['name']}第 1 张核验照片",rows).tap()
            image=dialog.get_by_role("img",name="带水印的盘点核验照片")
            image.wait_for()
            image.evaluate("el => el.decode()")
            page.keyboard.press("Escape")
            expect(dialog).to_have_count(0)
    check_ui(single,28,"此前逐项确认",True,0)
    check_ui(retained,39,"不在批内的草稿",False,0)
    assert not errors,errors
    return dict(order=order,reviewRows=len(after),firstUnchanged=len(members[order[0]]),reverted=len(changed),
                singleUnchanged=True,otherDraftRetained=True,earlierUndoStatus=rejected.status,
                undoAttempts=len(undos),undoVersions=restored["version"]-current["version"],
                photoPairsVerified=4,manual=manual,unchangedOtherBuildingAndSample=True,
                batches=[{"id":b["id"],"recordIds":b["recordIds"]} for b in batches])


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("site",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--cache",type=Path)
    parser.add_argument("--case",choices=("both","normal","retry"),default="both")
    args=parser.parse_args()
    with sync_playwright() as pw:
        browser=pw.chromium.launch()
        try:
            for name,width,order in [("normal",393,["电气","暖通"]),("retry",430,["暖通","电气"])]:
                if args.case not in ("both",name):
                    continue
                output=(args.output/name).resolve()
                output.mkdir(exist_ok=True,parents=True)
                with fixture(args.site,auth=Auth()) as (origin,engine):
                    runtime=mixed_inventory(engine,(args.cache or args.output/"runtime").resolve())
                    with patch("inventory_stocktake_engine.unpack_runtime.unpack_released_runtime",return_value=runtime):
                        page=browser.new_page(viewport={"width":width,"height":852},is_mobile=True,has_touch=True)
                        try:
                            report=run_case(page,origin,output,order,name=="retry")
                            (output/"result.json").write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding="utf8")
                            print("PASS",name,report["firstUnchanged"],report["reverted"],flush=True)
                        except Exception:
                            print(page.locator("body").inner_text()[-400:],flush=True)
                            page.screenshot(path=output/"error.png")
                            raise
                        finally:
                            page.close()
                            engine.close()
        finally:
            browser.close()


if __name__=="__main__":
    main()
