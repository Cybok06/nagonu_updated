"""Render the isolated report fixture and verify desktop/mobile interactions."""
import json
import runpy
from datetime import datetime
from pathlib import Path

from playwright.sync_api import sync_playwright, TimeoutError as BrowserTimeout

ROOT = Path(__file__).resolve().parents[1]
ReportTests = runpy.run_path(str(ROOT / 'tests/test_admin_reports.py'))['ReportTests']
fixture = ReportTests()
fixture.setUp()
for day in range(1, 29):
    fixture.order([fixture.line(amount=20 + day, profit_amount=2 + day / 10),
                   fixture.line('processing', amount=15)], created_at=datetime(2026, 11, day))
fixture.order([fixture.line('refunded', refund_amount=12)], store_slug='accra-shop')
fixture.db.afa_registrations.insert_one({'created_at': datetime(2026, 11, 4), 'status': 'pending'})
fixture.db.store_withdraw_requests.insert_one({'created_at': datetime(2026, 11, 9), 'status': 'paid', 'amount': 80})
response = fixture.client.get('/admin/report?period=specific_month&month=2026-11')
assert response.status_code == 200
html = response.get_data(as_text=True)
(ROOT / 'artifacts/report-preview.html').write_text(html, encoding='utf-8')
with sync_playwright() as playwright:
    browser = playwright.chromium.launch(headless=True, channel='chrome')
    page = browser.new_page(viewport={'width': 1440, 'height': 1100}, device_scale_factor=1)
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.route('**/res.cloudinary.com/**', lambda route: route.abort())
    try:
        page.set_content(html, wait_until='load', timeout=15000)
    except BrowserTimeout:
        page.wait_for_function("typeof bootstrap !== 'undefined' && typeof updateDates === 'function'")
    page.wait_for_timeout(400)
    print(page.locator('main').evaluate('(el)=>({margin:getComputedStyle(el).marginLeft,width:el.getBoundingClientRect().width,left:el.getBoundingClientRect().left,viewport:innerWidth,styles:document.styleSheets.length})'))
    assert page.locator('main').evaluate('(el)=>el.getBoundingClientRect().left >= 260')
    print(page.locator('main > div').evaluate('(el)=>({left:el.getBoundingClientRect().left,width:el.getBoundingClientRect().width,parent:el.parentElement.outerHTML.slice(0,80)})'))
    assert page.locator('main > div').evaluate('(el)=>el.getBoundingClientRect().left >= 260')
    page.screenshot(path=str(ROOT / 'artifacts/report-desktop.png'), full_page=True, animations='disabled')
    assert page.locator('#panel-overview').is_visible()
    page.locator('#tab-profit').click()
    assert page.locator('#panel-profit').is_visible()
    page.locator('#panel-profit .table-search').first.fill('2026-11-12')
    assert page.locator('#panel-profit table').first.locator('tbody tr:visible').count() == 1
    page.locator('#panel-profit .table-search').first.fill('')
    for tab in ('orders', 'customers', 'wallets', 'afa', 'overview'):
        page.locator('#tab-' + tab).click()
        assert page.locator('#panel-' + tab).is_visible()
    page.locator('#period').select_option('custom')
    assert page.locator('#start').is_visible() and page.locator('#end').is_visible()
    assert not page.locator('#month').is_visible()
    page.set_viewport_size({'width': 390, 'height': 844})
    page.locator('#panel-overview').wait_for(state='visible')
    page.wait_for_timeout(400)
    page.screenshot(path=str(ROOT / 'artifacts/report-mobile.png'), full_page=True, animations='disabled')
    assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth')
    page.locator('.navbar-toggler').click()
    assert page.locator('#adminDrawer').is_visible()
    assert page.locator('#adminDrawer a[href="/admin/report"]').is_visible()
    assert not errors, errors
    print(json.dumps({'desktop': 'passed', 'mobile': 'passed', 'tabs': 'passed',
                      'table_search': 'passed', 'date_controls': 'passed', 'javascript_errors': errors}))
    browser.close()
