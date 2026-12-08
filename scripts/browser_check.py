import asyncio,json
from pathlib import Path
from playwright.async_api import async_playwright

async def main():
    async with async_playwright() as p:
        binary=next(Path('/home/tam/.cache/ms-playwright/chromium_headless_shell-1248').rglob('chrome-headless-shell'))
        browser=await p.chromium.launch(executable_path=str(binary),headless=True,args=['--no-sandbox','--disable-dev-shm-usage'])
        page=await browser.new_page(viewport={'width':1400,'height':1000})
        errors=[]
        failed_requests=[]
        page.on('response',lambda response:failed_requests.append({'url':response.url,'status':response.status}) if response.status>=400 else None)
        page.on('pageerror',lambda e:errors.append(str(e)))
        await page.goto('http://127.0.0.1:8000',wait_until='networkidle',timeout=90000)
        await page.screenshot(path='artifacts/ui-overview.png',full_page=True)
        options=await page.locator('#run option').count()
        if options:
            await page.locator('#window').select_option('1440')
            await page.wait_for_load_state('networkidle')
            await page.locator('#metric').select_option('geo')
            await page.wait_for_load_state('networkidle')
            await page.locator('#geography').wait_for(state='visible',timeout=60000)
            await page.locator('section').filter(has=page.locator('#geography')).screenshot(path='artifacts/ui-geography.png')
        result={'failed_requests':failed_requests,'console_errors':errors,'available_pass_runs':options,'title':await page.title(),'dataset_visible':await page.locator('#dataset').inner_text()}
        Path('artifacts/ui-verification.json').write_text(json.dumps(result,indent=2))
        print(json.dumps({'console_errors':errors,'pass_runs':options,'title':result['title']}))
        await browser.close()
        assert not errors and not failed_requests

asyncio.run(main())
