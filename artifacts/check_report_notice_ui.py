"""Check dashboard notice persistence without accessing the live database."""
import json
import runpy
from pathlib import Path

from flask import render_template, session
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
ReportTests = runpy.run_path(str(ROOT / 'tests/test_admin_reports.py'))['ReportTests']
fixture = ReportTests()
fixture.setUp()


def notice_page(identity):
    with fixture.app.test_request_context('/admin/dashboard'):
        session.update(admin_id=identity, role='admin', admin_logged_in=True)
        notice = render_template('admin_report_notice.html')
    return ('<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">'
            '<link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css">'
            '</head><body>' + notice +
            '<script src="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/js/bootstrap.bundle.min.js"></script></body></html>')


with sync_playwright() as playwright:
    browser = playwright.chromium.launch(headless=True, channel='chrome')
    page = browser.new_page(viewport={'width': 1200, 'height': 850})
    errors = []
    page.on('pageerror', lambda error: errors.append(str(error)))
    page.route('http://report-notice.test/**', lambda route: route.fulfill(
        content_type='text/html', body=notice_page('admin-b' if route.request.url.endswith('/other') else 'admin-a')))
    page.goto('http://report-notice.test/dashboard', wait_until='domcontentloaded')
    modal = page.locator('#reportWelcomeModal')
    modal.wait_for(state='visible')
    assert page.get_by_role('link', name='View Reports').get_attribute('href') == '/admin/report'
    page.screenshot(path=str(ROOT / 'artifacts/report-notice-desktop.png'), animations='disabled')
    page.get_by_role('button', name='Maybe later').click()
    modal.wait_for(state='hidden')
    page.reload(wait_until='domcontentloaded')
    modal.wait_for(state='visible')
    page.get_by_label('Do not show again').check()
    assert page.evaluate("localStorage.getItem('nagonu:report-welcome-dismissed:v1:admin-a')") == '1'
    page.reload(wait_until='load')
    assert not modal.is_visible()
    page.set_viewport_size({'width': 390, 'height': 844})
    page.goto('http://report-notice.test/other', wait_until='domcontentloaded')
    modal.wait_for(state='visible')
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth')
    page.screenshot(path=str(ROOT / 'artifacts/report-notice-mobile.png'), animations='disabled')
    assert not errors, errors
    print(json.dumps({'first_visit': 'passed', 'maybe_later_returns': 'passed',
                      'do_not_show_persists': 'passed', 'separate_admin_preferences': 'passed',
                      'mobile_layout': 'passed', 'javascript_errors': errors}))
    browser.close()
