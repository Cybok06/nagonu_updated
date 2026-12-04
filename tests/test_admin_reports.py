"""Report accounting and HTTP checks against an isolated in-memory database."""
import importlib.util
import re
import sys
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import mongomock
from bson import ObjectId
from flask import Flask

ROOT = Path(__file__).resolve().parents[1]


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.db = mongomock.MongoClient().db
        spec = importlib.util.spec_from_file_location('isolated_admin_reports', ROOT / 'admin_reports.py')
        self.mod = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {'db': types.SimpleNamespace(db=self.db)}):
            spec.loader.exec_module(self.mod)
        self.app = Flask(__name__, template_folder=str(ROOT / 'templates'))
        self.app.secret_key = 'test-only'
        self.app.register_blueprint(self.mod.admin_reports_bp)
        self.app.context_processor(lambda: dict(pending_orders_count=0, undelivered_orders_count=0,
            pending_complaints_count=0, blocked_phone_numbers_count=0, pending_manual_deposits_count=0))
        sidebar = (ROOT / 'templates/admin_sidebar.html').read_text(encoding='utf-8')
        for endpoint in set(re.findall(r"url_for\('([^']+)'", sidebar)) | {'login.login'}:
            if endpoint not in self.app.view_functions:
                self.app.add_url_rule('/stub/' + endpoint, endpoint=endpoint, view_func=lambda: 'stub')
        self.client = self.app.test_client()
        with self.client.session_transaction() as session:
            session.update(admin_logged_in=True, role='admin', username='Admin')
        self.uid = ObjectId()
        self.db.users.insert_one({'_id': self.uid, 'username': 'Akosua', 'role': 'customer',
                                  'created_at': datetime(2026, 11, 1)})
        self.start, self.end = datetime(2026, 11, 1), datetime(2026, 12, 1)
        self.filters = {'group': 'day'}

    def order(self, items, **fields):
        row = dict(user_id=self.uid, status='processing', created_at=datetime(2026, 11, 12),
                   paid_from='from_account', items=items)
        row.update(fields)
        self.db.orders.insert_one(row)

    def line(self, status='delivered', **fields):
        row = dict(serviceName='MTN', amount=12, base_amount=10, profit_amount=2, line_status=status)
        row.update(fields)
        return row

    def test_partial_refund_pending_and_failed_lines(self):
        self.order([self.line(), self.line('refunded', refund_amount=10),
                    self.line('processing'), self.line('failed'), self.line('skipped_duplicate_in_cart')])
        result = self.mod.collect_orders(self.start, self.end, self.filters)
        totals = result['totals']
        self.assertEqual((totals['orders'], totals['sales'], totals['profit']), (1, 12, 2))
        self.assertEqual((totals['pending_profit'], totals['refunded']), (2, 10))
        self.assertEqual(totals['success_rate'], 25)
        self.assertEqual(result['rows']['services'][0]['orders'], 1)
        self.assertEqual(len(result['rows']['trend']), 30)

    def test_store_platform_and_checker_earnings_do_not_double_count(self):
        self.order([self.line(amount=15, base_amount=12, profit_amount=2, store_profit_amount=3),
                    self.line('completed', amount=20, base_amount=15, profit_amount=5,
                              store_profit_amount=5, service_type='RESULTS_CHECKER')], store_slug='shop')
        totals = self.mod.collect_orders(self.start, self.end, self.filters)['totals']
        self.assertEqual((totals['sales'], totals['charged'], totals['profit'], totals['store_profit']),
                         (35, 27, 2, 8))
        self.assertEqual(totals['missing_profit'], 1)

    def test_filters_and_end_date_boundary(self):
        self.order([self.line(agent_id='agent-a'), self.line(serviceName='Telecel')])
        self.order([self.line()], created_at=self.end)
        filters = dict(group='day', service='mtn', customer='Akosua', agent='agent-a', payment='from_account')
        result = self.mod.collect_orders(self.start, self.end, filters)
        self.assertEqual((result['totals']['orders'], result['totals']['lines']), (1, 1))
        self.assertEqual(result['rows']['customers'][0]['label'], 'Akosua')
        self.assertEqual(self.mod.collect_orders(self.start, self.end, {'store': 'missing'})['totals']['orders'], 0)

    def test_unknown_historical_profit_is_flagged(self):
        self.order([], status='delivered', total_amount=50, profit_amount_total=15)
        result = self.mod.collect_orders(self.start, self.end, self.filters)
        self.assertEqual(result['legacy'], 1)
        self.assertEqual(result['totals']['profit'], 0)
        self.assertEqual(result['totals']['missing_profit'], 1)

    def test_whole_parent_refund_overrides_line_outcome(self):
        self.order([self.line()], status='refunded')
        result = self.mod.collect_orders(self.start, self.end, self.filters)
        self.assertEqual(result['totals']['profit'], 0)
        self.assertEqual(result['totals']['refunded'], 12)

    def test_date_ranges_and_invalid_input(self):
        now = datetime(2026, 12, 4, 10)
        for preset in self.mod.PRESETS:
            args = dict(period=preset, day='2026-11-05', month='2024-02', start='2026-11-01', end='2026-11-30')
            start, end = self.mod.period(args, now)
            if preset != 'all':
                self.assertLess(start, end)
        self.assertEqual(self.mod.period({'period': 'specific_month', 'month': '2024-02'}, now),
                         (datetime(2024, 2, 1), datetime(2024, 3, 1)))
        self.assertEqual(self.client.get('/admin/report?period=custom&start=2026-12-03&end=2026-12-01').status_code, 400)

    def test_page_empty_state_sidebar_and_export(self):
        response = self.client.get('/admin/report?period=specific_month&month=2026-11')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        self.assertEqual(html.count('<span class="nav-label">Report</span>'), 2)
        self.assertIn('No activity matches this selection.', html)
        self.order([self.line(serviceName='=EVIL()')])
        response = self.client.get('/admin/report?period=specific_month&month=2026-11&export=services')
        self.assertEqual(response.status_code, 200)
        self.assertIn("'=EVIL()", response.get_data(as_text=True))
        self.assertIn('attachment;', response.headers['Content-Disposition'])

    def test_database_failure_is_not_presented_as_zero(self):
        with patch.object(self.mod, 'collect_orders', side_effect=RuntimeError('offline')), self.assertLogs(self.app.logger, level='ERROR'):
            response = self.client.get('/admin/report')
        self.assertEqual(response.status_code, 503)
        self.assertIn('temporarily unavailable', response.get_data(as_text=True))

    def test_activity_uses_event_dates_and_current_customer_counts_render(self):
        self.db.balance_logs.insert_many([
            {'created_at': datetime(2026, 11, 5), 'action': 'deposit', 'delta': 100},
            {'created_at': datetime(2026, 11, 6), 'action': 'withdraw', 'delta': -12},
            {'created_at': datetime(2026, 12, 1), 'action': 'deposit', 'delta': 999}])
        self.db.transactions.insert_one({'created_at': datetime(2026, 11, 8), 'type': 'refund',
                                         'status': 'success', 'amount': 12})
        self.db.afa_registrations.insert_one({'created_at': datetime(2026, 11, 8), 'status': 'pending'})
        self.db.store_withdraw_requests.insert_one({'created_at': datetime(2026, 11, 9),
                                                    'status': 'paid', 'amount': 20})
        result = self.mod.supplementary(self.start, self.end)
        self.assertEqual(result['customers'], dict(total=1, active=1, blocked=0, new=1))
        self.assertEqual((result['flow']['deposit'], result['flow']['withdraw']), (100, 12))
        self.assertEqual(result['refunds']['amount'], 12)
        self.assertEqual(result['afa_total'], 1)
        self.assertEqual(result['payouts']['paid']['amount'], 20)
        html = self.client.get('/admin/report?period=specific_month&month=2026-11').get_data(as_text=True)
        self.assertNotIn('bound method', html)

    def test_login_required_even_for_csv(self):
        with self.client.session_transaction() as session:
            session.clear()
        self.assertEqual(self.client.get('/admin/report?export=services').status_code, 302)


if __name__ == '__main__':
    unittest.main()
