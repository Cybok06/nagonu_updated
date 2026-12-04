"""Read-only admin reporting, using original sale values and line-level outcomes."""
import csv
import io
import math
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from flask import Blueprint, Response, current_app, redirect, render_template, request, session, url_for

from db import db

admin_reports_bp = Blueprint('admin_reports', __name__)
SUCCESS = {'delivered', 'success', 'completed', 'paid'}
PENDING = {'pending', 'processing', 'queued', 'initiated'}
PRESETS = {'today': 'Today', 'yesterday': 'Yesterday', 'last7': 'Last 7 days',
           'week': 'This week', 'month': 'This month', 'last_month': 'Last month',
           'year': 'This year', 'all': 'All time', 'day': 'Specific day',
           'specific_month': 'Specific month', 'custom': 'Custom dates'}


def number(value):
    try:
        result = float(value or 0)
        return result if math.isfinite(result) else 0.0
    except (TypeError, ValueError):
        return 0.0


def period(args, now=None):
    now = now or datetime.now(timezone.utc).replace(tzinfo=None)
    today = now.replace(hour=0, minute=0, second=0, microsecond=0)
    preset = args.get('period', 'month')
    if preset not in PRESETS:
        raise ValueError('Choose a valid reporting period.')
    end = today + timedelta(days=1)
    if preset == 'today':
        start = today
    elif preset == 'yesterday':
        start, end = today - timedelta(days=1), today
    elif preset == 'last7':
        start = today - timedelta(days=6)
    elif preset == 'week':
        start = today - timedelta(days=today.weekday())
    elif preset == 'month':
        start = today.replace(day=1)
    elif preset == 'last_month':
        end = today.replace(day=1)
        start = (end - timedelta(days=1)).replace(day=1)
    elif preset == 'year':
        start = today.replace(month=1, day=1)
    elif preset == 'all':
        start, end = None, None
    elif preset == 'day':
        start = datetime.strptime(args.get('day', ''), '%Y-%m-%d')
        end = start + timedelta(days=1)
    elif preset == 'specific_month':
        start = datetime.strptime(args.get('month', ''), '%Y-%m')
        end = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
    else:
        start = datetime.strptime(args.get('start', ''), '%Y-%m-%d')
        end = datetime.strptime(args.get('end', ''), '%Y-%m-%d') + timedelta(days=1)
    if start and start >= end:
        raise ValueError('The end date must be on or after the start date.')
    return start, end


def date_query(start, end):
    return {'created_at': {'$gte': start, '$lt': end}} if start else {}


def bucket(dt, group):
    if not isinstance(dt, datetime):
        return 'Undated'
    if group == 'month':
        return dt.strftime('%Y-%m')
    if group == 'week':
        return (dt - timedelta(days=dt.weekday())).strftime('%Y-%m-%d')
    return dt.strftime('%Y-%m-%d')


def metric():
    return dict(orders=0, lines=0, sales=0.0, charged=0.0, profit=0.0, pending_profit=0.0,
                store_profit=0.0, refunded=0.0, missing_profit=0)


def line_values(order, item):
    """Profit is recognized only on fulfilled lines; refund values stay in their own column."""
    parent = str(order.get('status') or 'unknown').lower()
    state = str(item.get('line_status') or '').lower()
    api = str(item.get('api_status') or '').lower()
    if order.get('refunded_at') or parent == 'refunded' or item.get('refunded_at') or state == 'refunded':
        state = 'refunded'
    elif state.startswith('skipped') or api == 'skipped':
        state = 'skipped'
    elif not state:
        state = 'delivered' if api == 'success' else parent
    values = metric()
    values['lines'] = 1
    amount = number(item.get('amount'))
    is_store = bool(order.get('store_slug') or (order.get('debug') or {}).get('store_checkout'))
    # Store base_amount is the platform charge, while amount includes the store markup.
    charged = number(item.get('base_amount')) if is_store else amount
    if state == 'refunded':
        values['refunded'] = number(item.get('refund_amount', charged))
        return state, values
    if state not in SUCCESS | PENDING:
        return state, values
    profit = number(item.get('profit_amount'))
    store_profit = number(item.get('store_profit_amount')) if is_store else 0.0
    # Store checker checkout writes the store's markup to both profit fields.
    checker = str(item.get('service_type') or '').upper() == 'RESULTS_CHECKER'
    if is_store and checker:
        profit = 0.0
    values['missing_profit'] = int(item.get('profit_amount') is None or (is_store and checker))
    if state in SUCCESS:
        values.update(sales=amount, charged=charged, profit=profit, store_profit=store_profit)
    else:
        values['pending_profit'] = profit
    return state, values


def add(target, values):
    for key, value in values.items():
        target[key] += value


def collect_orders(start, end, filters):
    query = date_query(start, end)
    if filters.get('store'):
        query['store_slug'] = filters['store']
    if filters.get('payment'):
        query['paid_from'] = filters['payment']
    customer = filters.get('customer', '')
    if customer:
        ids = [customer]
        if ObjectId.is_valid(customer):
            ids.append(ObjectId(customer))
        ids.extend(u['_id'] for u in db.users.find(
            {'$or': [{'username': customer}, {'name': customer}, {'phone': customer}]}, {'_id': 1}))
        query['user_id'] = {'$in': ids}
    totals = metric()
    groups = {key: defaultdict(metric) for key in ('trend', 'services', 'offers', 'customers', 'agents', 'stores')}
    statuses, line_statuses = Counter(), Counter()
    count, legacy, fulfilled_orders = 0, 0, 0
    projection = {'created_at': 1, 'status': 1, 'items': 1, 'user_id': 1, 'store_slug': 1,
                  'debug.store_checkout': 1, 'refunded_at': 1, 'total_amount': 1,
                  'charged_amount': 1, 'profit_amount_total': 1}
    for order in db.orders.find(query, projection):
        items = order.get('items') or []
        if not items:
            legacy += 1
            # Historical totals cannot safely be allocated to a product or agent.
            items = [{'amount': order.get('total_amount', order.get('charged_amount')),
                      'base_amount': order.get('charged_amount'),
                      'serviceName': 'Unallocated historical orders'}]
        matched, fulfilled = False, False
        order_groups = set()
        for item in items:
            service = str(item.get('serviceName') or 'Unknown service')
            if filters.get('service') and filters['service'].casefold() not in service.casefold():
                continue
            obj = item.get('value_obj') if isinstance(item.get('value_obj'), dict) else {}
            agent = str(item.get('agent_id') or item.get('agentId') or obj.get('agent_id') or obj.get('agentId') or '')
            if filters.get('agent') and filters['agent'] != agent:
                continue
            state, values = line_values(order, item)
            if filters.get('status') and filters['status'] != state:
                continue
            matched = True
            fulfilled = fulfilled or state in SUCCESS
            add(totals, values)
            line_statuses[state] += 1
            keys = {'trend': bucket(order.get('created_at'), filters.get('group', 'day')),
                    'services': service,
                    'offers': service + ' / ' + str(obj.get('label') or obj.get('volume') or item.get('value') or 'Unspecified'),
                    'customers': str(order.get('user_id') or 'Guest'),
                    'stores': str(order.get('store_slug') or 'Main dashboard')}
            if agent:
                keys['agents'] = agent
            for group, key in keys.items():
                add(groups[group][key], values)
                order_groups.add((group, key))
        if matched:
            count += 1
            fulfilled_orders += int(fulfilled)
            statuses[str(order.get('status') or 'unknown').lower()] += 1
            for group, key in order_groups:
                groups[group][key]['orders'] += 1
    totals['orders'] = count
    totals['margin'] = totals['profit'] / totals['charged'] * 100 if totals['charged'] else 0
    totals['fulfilled_orders'] = fulfilled_orders
    totals['average'] = totals['sales'] / fulfilled_orders if fulfilled_orders else 0
    eligible = sum(v for k, v in line_statuses.items() if k != 'skipped')
    totals['success_rate'] = sum(line_statuses[k] for k in SUCCESS) / eligible * 100 if eligible else 0
    # Resolve only identifiers actually present in the report.
    ids = {key for group in ('customers', 'agents') for key in groups[group] if ObjectId.is_valid(key)}
    names = {str(u['_id']): u.get('username') or u.get('name') or u.get('phone') or str(u['_id'])
             for u in db.users.find({'_id': {'$in': [ObjectId(key) for key in ids]}},
                                    {'username': 1, 'name': 1, 'phone': 1})}
    rows = {}
    for group, mapping in groups.items():
        entries = [dict(label=names.get(key, key), identifier=key, **value) for key, value in mapping.items()]
        rows[group] = sorted(entries, key=(lambda r: r['label']) if group == 'trend'
                             else (lambda r: (-r['sales'], r['label'])))
    # Keep empty dates visible in the chart and time series.
    if start:
        cursor = start
        while cursor < end:
            key = bucket(cursor, filters.get('group', 'day'))
            if key not in groups['trend']:
                rows['trend'].append(dict(label=key, identifier=key, **metric()))
                groups['trend'][key] = metric()
            cursor += timedelta(days=1)
        rows['trend'].sort(key=lambda r: r['label'])
    return dict(totals=totals, rows=rows, statuses=dict(statuses), line_statuses=dict(line_statuses), legacy=legacy)


def supplementary(start, end):
    """Activity uses its own event dates, independent of sales-specific filters."""
    query = date_query(start, end)
    flow = Counter()
    for row in db.balance_logs.find(query, {'action': 1, 'delta': 1}):
        if row.get('action') in ('deposit', 'withdraw'):
            flow[row['action']] += abs(number(row.get('delta')))
    refunds = list(db.transactions.aggregate([
        {'$match': {**query, 'type': 'refund', 'status': 'success'}},
        {'$group': {'_id': None, 'amount': {'$sum': '$amount'}, 'count': {'$sum': 1}}}]))
    afa = Counter()
    for row in db.afa_registrations.find(query, {'status': 1}):
        afa[str(row.get('status') or 'pending').lower()] += 1
    payouts = defaultdict(lambda: dict(count=0, amount=0.0))
    for row in db.store_withdraw_requests.find(query, {'status': 1, 'amount': 1}):
        status = str(row.get('status') or 'pending').lower()
        payouts[status]['count'] += 1
        payouts[status]['amount'] += number(row.get('amount'))
    def balance(collection, field):
        rows = list(collection.aggregate([{'$group': {'_id': None, 'amount': {'$sum': {
            '$convert': {'input': '$' + field, 'to': 'double', 'onError': 0, 'onNull': 0}}}}}]))
        return number(rows[0]['amount']) if rows else 0.0
    customers = Counter(total=0, active=0, blocked=0, new=0)
    for row in db.users.find({'role': 'customer'}, {'status': 1, 'created_at': 1}):
        customers['total'] += 1
        customers['blocked' if str(row.get('status') or '').lower() == 'blocked' else 'active'] += 1
        created = row.get('created_at')
        if not start or (isinstance(created, datetime) and start <= created < end):
            customers['new'] += 1
    return dict(flow=flow, refunds=refunds[0] if refunds else {'amount': 0, 'count': 0},
                afa=dict(afa), afa_total=sum(afa.values()), payouts=dict(payouts), customers=dict(customers),
                user_balance=balance(db.balances, 'amount'),
                store_balance=balance(db.store_accounts, 'total_profit_balance'))


def csv_response(report, section, label):
    output = io.StringIO(newline='')
    writer = csv.writer(output)
    writer.writerow(['Period', label, 'Currency', 'GHS', 'Timezone', 'Africa/Accra'])
    writer.writerow(['Section', section])
    writer.writerow(['Name', 'ID', 'Orders', 'Lines', 'Fulfilled sales', 'Platform charged', 'Trading profit',
                     'Pending profit', 'Store earnings', 'Refunded (order cohort)', 'Missing profit lines'])
    for row in report['rows'][section]:
        # Prevent spreadsheet formulas from running in user-controlled names/identifiers.
        def safe(value):
            text = str(value)
            return "'" + text if text.lstrip().startswith(('=', '+', '-', '@')) else text
        writer.writerow([safe(row['label']), safe(row['identifier']), row['orders'], row['lines'],
                         *[f'{row[k]:.2f}' for k in ('sales', 'charged', 'profit', 'pending_profit', 'store_profit', 'refunded')],
                         row['missing_profit']])
    return Response('\ufeff' + output.getvalue(), mimetype='text/csv',
                    headers={'Content-Disposition': f'attachment; filename=report-{section}.csv',
                             'Cache-Control': 'no-store'})


@admin_reports_bp.route('/admin/report')
def report_page():
    if not session.get('admin_logged_in'):
        return redirect(url_for('login.login'))
    filters = {key: request.args.get(key, '').strip() for key in
               ('service', 'customer', 'agent', 'store', 'payment', 'status', 'group')}
    filters['group'] = filters['group'] if filters['group'] in ('day', 'week', 'month') else 'day'
    error, report, extra, comparison = None, None, None, None
    status_code = 200
    label = ''
    try:
        try:
            start, end = period(request.args)
        except (ValueError, OverflowError):
            raise ValueError('Enter a valid day, month, or date range. The end date must follow the start date.')
        label = f'{start:%d %b %Y} – {end - timedelta(days=1):%d %b %Y}' if start else 'All time'
        report = collect_orders(start, end, filters)
        if request.args.get('export'):
            section = request.args.get('export')
            if section not in report['rows']:
                raise ValueError('Choose a valid report table to export.')
            return csv_response(report, section, label)
        extra = supplementary(start, end)
        if start and request.args.get('compare', '1') == '1':
            previous = collect_orders(start - (end - start), start, filters)['totals']
            comparison = {}
            for key in ('sales', 'profit', 'orders'):
                old, current = previous[key], report['totals'][key]
                comparison[key] = dict(previous=old, difference=current - old,
                                       percent=(current - old) / abs(old) * 100 if old else None)
    except ValueError as exc:
        error = str(exc)
        report = None
        status_code = 400
    except Exception:
        # Never display a failed database query as a genuine zero-valued financial report.
        current_app.logger.exception('Admin report generation failed')
        error = 'Report data is temporarily unavailable. Please try again.'
        report = None
        status_code = 503
    response = Response(render_template('admin_report.html', report=report, extra=extra,
        comparison=comparison, error=error, filters=filters, presets=PRESETS,
        period_label=label, generated=datetime.now(timezone.utc).strftime('%d %b %Y, %H:%M UTC')))
    response.headers['Cache-Control'] = 'no-store'
    return response, status_code
