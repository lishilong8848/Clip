"""Export the configured DingTalk workbook through its normal document controls."""
import asyncio
from pathlib import Path
import re
import time
from urllib.parse import urlsplit

from . import dingtalk_drill as drill


class AuthorizationNeeded(ValueError):
    pass


DOWNLOAD_TIMEOUT = 120
WHOLE_EXCEL = re.compile(
    r"^(?:下载为\s*|导出为\s*)?Excel(?:\s*表格)?(?:\s*[（(]\s*"
    r"(?:\.?xlsx(?:\s*[,，、]\s*表格整体)?|表格整体)\s*[）)])?$", re.I)


def is_source(url):
    actual, wanted = urlsplit(url), urlsplit(drill.SOURCE)
    return (actual.scheme, actual.netloc, actual.path.rstrip("/")) == (
        wanted.scheme, wanted.netloc, wanted.path.rstrip("/"))


async def visible(frames, selector):
    for frame in frames:
        matches = selector(frame)
        for i in range(min(await matches.count(), 12)):
            candidate = matches.nth(i)
            if await candidate.is_visible():
                return candidate
    return None


async def export_workbook(page, *, interactive=False):
    # Keep listening before clicking Excel: some document versions download immediately.
    downloads = []
    page.on("download", lambda item: downloads.append(item))
    await page.goto(drill.SOURCE, wait_until="domcontentloaded", timeout=45_000)
    stage = "menu"
    more_clicked = submenu_clicked = False
    deadline = time.monotonic() + (180 if interactive else 60)
    while time.monotonic() < deadline:
        if not is_source(page.url):
            if not interactive and urlsplit(page.url).hostname == "login.dingtalk.com":
                raise AuthorizationNeeded("钉钉登录已过期，请在程序主机重新扫码。")
            await page.wait_for_timeout(400)
            continue
        if downloads:
            file = downloads[0]
            if not file.suggested_filename.lower().endswith(".xlsx"):
                raise ValueError("钉钉返回的不是整表 Excel，请检查导出格式和附件选项。")
            try:
                path = Path(await asyncio.wait_for(file.path(), timeout=DOWNLOAD_TIMEOUT))
            except TimeoutError:
                raise ValueError("钉钉文件传输超时，本轮未同步。") from None
            if path.stat().st_size > drill.MAX_BYTES:
                raise ValueError("导出的 Excel 超过 16 MiB。")
            return path.read_bytes()
        frames = [page.main_frame] + [
            f for f in page.frames if f != page.main_frame and urlsplit(f.url).scheme == "https"
            and (urlsplit(f.url).hostname or "").endswith(".dingtalk.com")]
        denied = await visible(frames, lambda f: f.get_by_text(
            re.compile(r"^(无权访问|申请访问权限|暂无访问权限|没有下载权限|文档禁止下载)$")))
        if denied is not None:
            raise AuthorizationNeeded("当前钉钉账号没有文档访问或导出权限。")
        if not interactive and await visible(frames, lambda f: f.get_by_text(re.compile(r"^(扫码登录|请先登录钉钉)$"))) is not None:
            raise AuthorizationNeeded("请在程序主机重新验证钉钉登录。")
        if stage == "menu":
            excel = await visible(frames, lambda f: f.get_by_text(WHOLE_EXCEL))
            if excel is not None:
                await excel.click(timeout=3000)
                stage = "export"
                deadline = time.monotonic() + 120
                continue
            entry = await visible(frames, lambda f: f.get_by_text(re.compile(r"^(下载为|导出为|下载|导出)$")))
            if entry is not None and not submenu_clicked:
                await entry.hover(timeout=3000)
                await page.wait_for_timeout(300)
                if await visible(frames, lambda f: f.get_by_text(WHOLE_EXCEL)) is None:
                    await entry.click(timeout=3000)
                submenu_clicked = True
                continue
            if not more_clicked:
                more = await visible(frames, lambda f: f.locator(
                    "[data-testid='doc-header-more-button'], [data-role='headerMoreMenu'], "
                    "[aria-label='更多'], [title='更多'], button:text-is('更多'), "
                    "[data-testid='doc-header-download-button'], [data-role='headerDownload']"))
                if more is not None:
                    await more.click(timeout=3000)
                    more_clicked = True
                    continue
        elif stage == "export":
            proceed = await visible(frames, lambda f: f.get_by_role("button", name="继续下载", exact=True))
            if proceed is not None:
                await proceed.click(timeout=3000)
            else:
                final = await visible(frames, lambda f: f.get_by_role("button", name="导出", exact=True))
                if final is not None:
                    attachments = await visible(frames, lambda f: f.get_by_role("checkbox", name=re.compile("附件")))
                    if attachments is not None:
                        await attachments.uncheck(timeout=3000)
                    elif await visible(frames, lambda f: f.get_by_text("包含所选范围中的附件", exact=True)) is not None:
                        raise ValueError("无法核实导出附件选项，请检查钉钉的导出对话框。")
                    await final.click(timeout=3000)
                    stage = "download"
        await page.wait_for_timeout(300)
    if not is_source(page.url):
        raise AuthorizationNeeded("未完成钉钉登录，请在程序主机使用有导出权限的账号扫码。")
    raise ValueError("未取得本轮整表 Excel，请检查文档的下载权限及导出菜单。")


def download(profile, *, interactive=False):
    return asyncio.run(_download(profile, interactive))


async def _download(profile, interactive):
    from playwright.async_api import async_playwright

    profile.mkdir(parents=True, exist_ok=True)
    async with async_playwright() as driver:
        browser = await driver.chromium.launch_persistent_context(
            str(profile), channel="msedge", headless=not interactive,
            accept_downloads=True, viewport={"width": 1440, "height": 1000})
        try:
            page = browser.pages[0] if browser.pages else await browser.new_page()
            return await export_workbook(page, interactive=interactive)
        finally:
            await browser.close()
