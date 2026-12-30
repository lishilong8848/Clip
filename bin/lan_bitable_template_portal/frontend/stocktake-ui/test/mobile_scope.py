"""Touch regression on the built portal and local fixture engine. No live data."""
import argparse
import json
from pathlib import Path
import re
from shutil import copyfile
from unittest.mock import patch

from shell_e2e import API, MONTH, PNG, FixtureAuth, expect, fixture, read, sync_playwright, urlencode
from inventory_stocktake_engine.unpack_runtime import unpack


class Auth(FixtureAuth):
    specialty = None

    def account_profile(self, owner):
        profile = super().account_profile(owner)
        if owner == "full_engineer":
            profile.update(level="L2", category="engineer", specialties=["电气专业"],
                modules=["inventory_stocktake", "inventory_stocktake_manage"])
        if self.specialty and owner == "writer":
            # Granular grants remain scoped to the assigned specialty only.
            profile.update(level="L2", category="engineer", specialties=[self.specialty],
                modules=["inventory_stocktake", "inventory_stocktake_update", "inventory_stocktake_confirm"])
        return profile


def mixed_inventory(engine, cache):
    """Use the packaged engine with only the in-memory stock adapter extended."""
    assert engine.mode == "fixture" and "stocktake-fixture" in engine.ledger.parts
    package = engine.package
    proof = json.loads((package / "runtime-bundle-proof.json").read_text(encoding="utf8"))
    runtime = unpack(package / "engine-runtime-win64.zip", proof["sha256"], cache)
    engine.package = engine.ledger.parent / "mobile-test-engine"
    engine.package.mkdir(parents=True)
    for file in ("engine.cjs", "ledger_authority.cjs", "closed_history.cjs", "runtime-bundle-proof.json"):
        copyfile(package / file, engine.package / file)
    adapter = (package / "fixture.cjs").read_text(encoding="utf8")
    (engine.package / "fixture.cjs").write_text(adapter + """
const seed = inventory[0];
for (let i = 1; i <= 270; i++) {
  const item = { ...seed, recordId:'recFixtureStockA'+i, name:'隔离物料'+i, sku:'TEST'+String(i).padStart(3,'0'),
    brand: i<=243 ? '筛选组' : '保留组',
    quantity:i, specialty: ['暖通','电气',''][i%3] };
  if (i<=3) Object.assign(inventory[i-1],item);
  else inventory.push(item);
}
// Force one of each specialty into the sample, without changing the sampling logic.
const snapshot = source.snapshot.bind(source);
source.snapshot = async (building,month) => {
  const data=await snapshot(building);
  const date=new Date((month || new Date(Date.now()+8*3600000).toISOString().slice(0,7))+'-03T12:00:00Z');
  date.setUTCMonth(date.getUTCMonth()-1);
  data.movements=data.items.filter(i=>i.building==='A楼').slice(0,3).map(i=>({
    recordId:'movement-'+i.recordId, ledgerRecordId:i.recordId, building:i.building, sku:i.sku,
    status:'已出库', type:'outbound', occurredAt:date.toISOString()
  }));
  return data;
};
""", encoding="utf8")
    return runtime


def exercise(page, origin, auth, output):
    page.set_default_timeout(30000)
    page.route("**/*", lambda route: route.continue_() if route.request.url.startswith(
        (origin + "/", "data:", "blob:")) else route.abort())
    errors, writes = [], []
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    page.on("request", lambda req: writes.append(req.url.split(API)[1]) if API in req.url and req.method=="POST" else None)
    params = {"building":"A楼", "month":MONTH}

    def button(name, parent=page):
        return parent.get_by_role("button", name=name, exact=True)

    def goto(scope):
        page.goto(origin + "/stocktake?" + urlencode(dict(params,scope=scope,filter="pending")))

    def sheet(scope, target=page):
        return read(target, origin, "sheet", scope=scope, **params)

    def ids(lines):
        return {line["inventory"]["recordId"] for line in lines}

    def lose_reply(action, *, commit=True):
        def interrupt(route):
            if commit:
                response = route.fetch()
                assert response.ok, (action, response.status, response.text()[:120])
            route.fulfill(status=503, json={"message":"隔离测试丢失回执"})
        page.route("**/stocktake/" + action, interrupt, times=1)

    def employee(parent):
        parent.get_by_role("combobox").fill("STK1")
        page.get_by_role("option", name=re.compile("盘点测试员工")).tap()

    read(page, origin, "session")
    goto("focus")
    button("生成本月清单").tap(timeout=60000)
    rows = page.locator("article.stocktake-row")
    rows.first.wait_for(timeout=60000)
    sample = sheet("sample")["lines"]
    full = sheet("review")["lines"]
    auth.specialty = "电气"
    inspector = page.context.browser.new_page(viewport={"width":393,"height":852},has_touch=True,is_mobile=True)
    inspector.route("**/*", lambda r: r.continue_() if r.request.url.startswith(
        (origin + "/", "data:", "blob:")) else r.abort())
    inspector.context.add_cookies([{"url":origin,"name":"fixture_actor","value":"second_writer"}])
    assert read(page,origin,"session")["principal"]["specialties"] == [auth.specialty]
    # A whole-building writer still has to respect the professional filter.
    inspector.goto(origin+"/stocktake?"+urlencode(dict(params,scope="review",filter="pending")))
    unscoped=button("一键确认",inspector)
    expect(unscoped).to_be_visible(timeout=20000)
    inspector.get_by_label("盘点专业",exact=True).select_option(label=auth.specialty)
    electrical = [l for l in full if l["inventory"]["specialty"]==auth.specialty]
    unscoped.tap()
    preview = inspector.get_by_role("dialog")
    expect(preview).to_contain_text(f"{len(electrical)} 项待确认")
    expect(preview).to_contain_text(auth.specialty)
    button("取消", preview).tap()
    inspector.goto("about:blank")
    result = {"month": MONTH, "specialty":auth.specialty, "buildingWriterFilteredCount":len(electrical)}
    for scope, link, original in (("sample","focus",sample), ("review","review",full)):
        goto(link)
        own = [l for l in original if l["inventory"]["specialty"] in ("",auth.specialty)]
        excluded = ids(original) - ids(own)
        assert own and excluded
        assert any(not l["inventory"]["specialty"] for l in own)
        expect(rows).to_have_count(min(50,len(own)), timeout=20000)
        prof = page.get_by_label("盘点专业", exact=True)
        expect(prof).to_have_value("own")
        bulk = button("一键确认本专业")
        if scope == "review":
            assert len(excluded) > 0
            other = "暖通" if auth.specialty == "电气" else "电气"
            prof.select_option(label=other)
            expect(rows).to_have_count(min(50,len(excluded)))
            expect(bulk).to_have_count(0)
            expect(rows.get_by_role("button",name="确认",exact=True)).to_have_count(0)
            expect(rows.get_by_role("button",name="拍照",exact=True)).to_have_count(0)
            prof.select_option("all")
            expect(rows).to_have_count(min(50,len(original)))
            prof.select_option("unassigned")
            expect(bulk).to_have_count(0)
            expect(rows.get_by_role("button",name="确认",exact=True)).to_have_count(0)
            prof.select_option(label=auth.specialty)
            expect(bulk).to_be_visible()
            prof.select_option("own")
            expect(rows).to_have_count(min(50,len(own)))
        else:
            expect(bulk).to_have_count(0)
        search = page.get_by_role("textbox",name="查找盘点条目")
        item = next(l for l in own if l["inventory"]["specialty"] and l["inventory"]["brand"]=="筛选组")
        title = item["inventory"]["name"]
        rid = item["inventory"]["recordId"]
        row = rows.filter(has=page.get_by_role("textbox", name=title+"实际数量",exact=True))
        amount = row.get_by_role("textbox",name=re.compile("实际数量$"))
        note = row.get_by_role("textbox",name=re.compile("差异说明$"))
        search.fill(item["inventory"]["sku"])
        expect(rows).to_have_count(1)
        amount.fill("0")
        note.fill("实点为零")
        search.fill("隐藏当前草稿")
        expect(rows).to_have_count(0)
        if scope=="review":
            expect(bulk).to_be_disabled()
        button("清除搜索和状态筛选").tap()
        search.fill(item["inventory"]["sku"])
        expect(amount).to_have_value("0")
        page.reload()
        search.fill(item["inventory"]["sku"])
        expect(amount).to_have_value("0")
        expect(note).to_have_value("实点为零")
        lose_reply("draft")
        with page.expect_response(lambda r:r.url.endswith(API+"draft") and r.status==503):
            button("暂存",row).tap()
        expect(row.get_by_text("草稿已保存", exact=True)).to_be_visible()
        line = lambda: next(l for l in sheet(scope)["lines"] if l["inventory"]["recordId"]==rid)
        assert line()["version"]==item["version"]+1 and line()["actualQuantity"]==0
        for i, label in enumerate(("拍照","选择相册")):
            lose_reply("photo", commit=bool(i))
            with page.expect_file_chooser() as chooser:
                button(label,row).tap()
            field = chooser.value
            assert field.element.get_attribute("capture") == ("environment" if i==0 else None)
            field.set_files({"name":f"test-{i}.png","mimeType":"image/png","buffer":PNG})
            button("重试上传",row).wait_for()
            assert len(line().get("photos",[]))==i+int(bool(i))
            with page.expect_response(lambda r:r.url.endswith(API+"photo") and r.ok):
                button("重试上传",row).tap()
            expect(button("重试上传",row)).to_have_count(0)
            assert len(line()["photos"])==i+1
            expect(amount).to_have_value("0")
        assert [p["source"] for p in line()["photos"]]==["camera","album"]
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1")
        page.screenshot(path=output/(scope+"-photos.png"))
        previous = line()["version"]
        if scope=="sample":
            employee(row)
            lose_reply("confirm")
            with page.expect_response(lambda r:r.url.endswith(API+"confirm") and r.status==503):
                button("确认",row).tap()
            expect(button("确认",row)).to_have_count(0)
            expected = {rid}
        else:
            search.fill(title + " " + item["inventory"]["sku"])
            expect(rows).to_have_count(1)
            bulk.tap()
            dialog = page.get_by_role("dialog")
            writable = [l for l in own if l["inventory"]["specialty"] == auth.specialty]
            assert ids(sheet(scope)["lines"])==ids(writable)
            def submit_batch(expected_ids, name):
                count=len(expected_ids)
                expect(dialog).to_contain_text(f"{count} 项待确认")
                expect(dialog).to_contain_text(auth.specialty)
                expect(dialog).to_contain_text("包含其他分页")
                if not dialog.get_by_role("combobox").input_value():
                    employee(dialog)
                page.screenshot(path=output/(name+".png"))
                lose_reply("bulk-confirm")
                if count == 1:
                    page.route("**/stocktake/bulk-status?*",lambda route:route.fulfill(
                        status=503,json={"message":"隔离测试首次核对中断"}),times=1)
                with page.expect_response(lambda r:r.url.endswith(API+"bulk-confirm") and r.status==503) as response:
                    button(f"确认这 {count} 项",dialog).tap()
                payload = response.value.request.post_data_json
                assert len(payload["lines"])==count and {l["recordId"] for l in payload["lines"]}==expected_ids
                if count == 1:
                    button("核对原批量请求",dialog).wait_for()
                    button("取消",dialog).tap()
                    search.fill("保留组")
                    expect(rows.first).to_be_visible()
                    button("查看处理结果").tap()
                    expect(dialog).to_contain_text("原批次 1 项")
                    button("核对原批量请求",dialog).tap()
                dialog.get_by_text(re.compile(f"库存核盘已确认 {count} 项")).wait_for()
                button("关闭",dialog).tap()
                expect(dialog).to_have_count(0)
                return payload

            first = submit_batch({rid},"review-one")
            first_read = sheet(scope,inspector)
            assert ids([l for l in first_read["lines"] if l["status"]=="confirmed"])=={rid}
            assert writes.count("bulk-confirm")==1
            result["retryAfterFilterChangeReadOnly"]=True
            hidden = next(l["inventory"] for l in writable if l["inventory"]["brand"]=="保留组")
            search.fill(hidden["sku"])
            hidden_amount=page.get_by_role("textbox",name=hidden["name"]+"实际数量",exact=True)
            hidden_amount.fill("39")
            # The retained local quantity has no difference note. It must neither block nor enter this batch.
            prof.select_option(label=auth.specialty)
            button("全部").tap()
            search.fill("筛选组 隔离物料")
            expected=ids(l for l in writable if l["inventory"]["brand"]=="筛选组")
            remaining=expected-{rid}
            assert 50<len(remaining)<100
            expect(rows).to_have_count(50)
            expect(page.get_by_text(f"第 1 / 2 页 · 共 {len(expected)} 项",exact=True)).to_be_visible()
            button("下一页").tap()
            expect(rows).to_have_count(len(expected)-50)
            bulk.tap()
            second=submit_batch(remaining,"review-bulk")
            assert first["clientMutationId"] != second["clientMutationId"]
            check=sheet(scope,inspector)
            assert check["latestBulk"]["count"]==len(remaining)
            assert set(check["latestBulk"]["recordIds"])==remaining
            assert ids(l for l in check["lines"] if l["status"]=="confirmed")==expected
            # Replay the same HTTP request after a lost response. The persistent job must be reused.
            replay=page.request.post(origin+API+"bulk-confirm",headers={"Origin":origin},data=second)
            assert replay.status==202 and replay.json()["id"]==second["clientMutationId"]
            assert sheet(scope,inspector)["version"]==check["version"]
            expect(bulk).to_be_disabled()
            search.fill(hidden["sku"])
            expect(hidden_amount).to_have_value("39")
            result["filteredBatch"]={"one":rid, "pages":2,"initiatedFromPage":2,"crossPageCount":len(remaining),
                "sameSpecialtySkipped":len(writable)-len(expected),"draftRetained":True,"replayedSameTask":True}
        after = sheet(scope,inspector)["lines"]
        assert ids([l for l in after if l["status"]=="confirmed"]) == expected
        assert not (expected & excluded)
        assert all(l["status"]=="draft" and l["version"]==1 for l in after if l["inventory"]["recordId"] not in expected)
        saved = next(l for l in after if l["inventory"]["recordId"]==rid)
        assert saved["version"]==previous+1 and saved["actualQuantity"]==0 and saved["note"]=="实点为零"
        assert len(saved["photos"])==2
        result[scope] = dict(defaultVisible=len(own), all=len(original), other=len(excluded),
                             unassigned=sum(not l["inventory"]["specialty"] for l in own), confirmed=sorted(expected),
                             savedZero=True, photos=2, lostReceiptRecovered=True)
        print(scope, len(expected), "confirmed of", len(original), flush=True)
    assert writes.count("draft")==2 and writes.count("confirm")==1 and writes.count("bulk-confirm")==2, writes
    # The full stocktake grant includes blank specialties on this building only.
    inspector.context.add_cookies([{"url":origin,"name":"fixture_actor","value":"full_engineer"}])
    inspector.goto(origin+"/stocktake?"+urlencode(dict(params,scope="review")))
    picker=inspector.get_by_label("盘点专业",exact=True)
    picker.select_option("unassigned")
    row=inspector.locator("article.stocktake-row").first
    amount=row.get_by_role("textbox",name=re.compile("实际数量$"))
    amount.fill("0")
    row.get_by_role("textbox",name=re.compile("差异说明$")).fill("共享条目实盘为零")
    with inspector.expect_response(lambda r:r.url.endswith(API+"draft")) as saved:
        button("暂存",row).tap()
    assert saved.value.status==201 and saved.value.json()["line"]["actualQuantity"]==0
    picker.select_option(label="暖通")
    expect(amount).to_be_disabled()
    expect(button("一键盘平",inspector)).to_have_count(0)
    result['fullEngineerSharedDraft']=True
    assert not errors, errors
    inspector.close()
    result["writes"]=writes
    return result


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("site",type=Path)
    parser.add_argument("output",type=Path)
    args=parser.parse_args()
    output=args.output.resolve()
    output.mkdir(parents=True,exist_ok=True)
    auth=Auth()
    with fixture(args.site,auth=auth) as (origin, engine):
        runtime=mixed_inventory(engine,output/"runtime")
        with patch("inventory_stocktake_engine.unpack_runtime.unpack_released_runtime",return_value=runtime), sync_playwright() as pw:
            browser=pw.chromium.launch()
            page=browser.new_page(viewport={"width":393,"height":852},has_touch=True,is_mobile=True)
            try:
                result=exercise(page,origin,auth,output)
                (output/"stocktake.json").write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding="utf8")
                copyfile(engine.ledger,output/"fixture-ledger.json")
            except Exception:
                print(page.locator("body").inner_text()[-600:],flush=True)
                page.screenshot(path=output/"error.png")
                raise
            finally:
                browser.close()
                engine.close()


if __name__=="__main__":
    main()
