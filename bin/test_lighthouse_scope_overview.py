"""Run the native scope-overview endpoint with isolated projections, not Feishu."""
import ast
import asyncio
import copy
import sys
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fastapi import Request
from lan_bitable_template_portal.lighthouse_model import scoped_operation
from lan_bitable_template_portal.portal_service import PortalError
from lan_bitable_template_portal.module_access import MODULE_IDS, profession_query
from test_lighthouse_frontend_contracts import build_native_catalog

OPTIONS = [{'value': code, 'label': code + '楼'} for code in ('A', 'B', 'C', 'D', 'E', 'H', '110', 'CAMPUS', 'ALL')]


class ScopeOverviewTests(unittest.IsolatedAsyncioTestCase):
    async def test_campus_read_partitions_are_isolated_and_first_page_only(self):
        tree = ast.parse((Path(__file__).parent / 'clipflow_backend/main.py').read_text(encoding='utf-8-sig'))
        node = next(node for node in ast.walk(tree) if isinstance(node, ast.AsyncFunctionDef)
                    and node.name == '_desk_partitions')
        node.decorator_list = []
        auth = SimpleNamespace(scope_allowed=lambda session, code: code in session['allowed'])
        ns = dict(PortalRuntime=SimpleNamespace(auth_manager=auth), Request=Request, PortalError=PortalError, asyncio=asyncio)
        exec(compile(ast.Module([node], type_ignores=[]), 'test-campus', 'exec'), ns)
        calls = []

        def read(code):
            calls.append(code)
            if code == 'C':
                raise TimeoutError()
            return {'items': [code]}

        async def fetch(query):
            request = Request(dict(type='http', query_string=query.encode()))
            return await ns['_desk_partitions'](request, {'allowed': ['A', 'C', 'D']}, read)

        result = await fetch('scope=A&desk_scopes=A,B,C,D')
        self.assertEqual(result['partitions'], {
            'A': {'status': 200, 'scope': 'A', 'data': {'items': ['A']}},
            'B': {'status': 403}, 'C': {'status': 503},
            'D': {'status': 200, 'scope': 'D', 'data': {'items': ['D']}},
        })
        for query in ['A,A', 'A,ALL', 'B,C', 'A,B&page=2', 'A,B&page_size=5000']:
            with self.assertRaises(PortalError):
                await fetch('scope=A&desk_scopes='+query)
        self.assertEqual(calls, ['A', 'C', 'D'])

    async def run_endpoint(self, query, allowed=('ALL',), profile=None):
        session = {'allowed_scopes': list(allowed), 'user': {'open_id': 'fixture'}}
        service = Mock()
        service.get_scope_overview.side_effect = lambda **kw: {'source_snapshot_ready': True,
            'scope_options': OPTIONS, 'scopes': {scope: {'scope': scope, 'ongoing': 1} for scope in kw['scopes']}}
        auth = SimpleNamespace(filter_scope_options=lambda options, _session: options if 'ALL' in allowed else [o for o in options if o['value'] in allowed],
                               account_profile=lambda _: {'modules': list(MODULE_IDS), **(profile or {})},
                               filter_scope_overview=lambda data, _session: data)
        def authorized(_session, scope):
            if scope not in {o['value'] for o in OPTIONS} or ('ALL' not in allowed and scope not in allowed):
                raise PortalError('无权访问此楼栋')
            return scope
        controller = SimpleNamespace(_current_session=lambda _: session, _auth_required_response=lambda: {},
            _ensure_source_snapshot_background=Mock(), _get_ongoing=Mock(return_value=[]),
            _reconcile_orphan_started_items=Mock(), _authorized_scope_or_error=authorized,
            _cached_service_payload=lambda _key, loader: loader(), _json_ok=lambda _r, _s, data: data,
            _portal_error_response=lambda exc, default_status: {'error': str(exc), 'status': getattr(exc, 'status_code', default_status)})
        tree = ast.parse((Path(__file__).parent / 'clipflow_backend/main.py').read_text(encoding='utf-8-sig'))
        node = copy.deepcopy(next(node for node in ast.walk(tree) if isinstance(node, ast.AsyncFunctionDef) and node.name == 'scope_overview'))
        node.decorator_list = []
        namespace = {'self': controller, 'Request': Request, 'asyncio': asyncio, 'SCOPE_OPTIONS': OPTIONS, 'PortalError': PortalError,
            'profession_query': profession_query, '_workbench_connections': nullcontext,
            'PortalRuntime': SimpleNamespace(auth_manager=auth, service=service, _ongoing_items_marker=lambda _: 'fixture')}
        exec(compile(ast.fix_missing_locations(ast.Module(body=[node], type_ignores=[])), '<native-scope-overview>', 'exec'), namespace)
        request = Request({'type': 'http', 'method': 'GET', 'path': '/api/scope-overview', 'query_string': query.encode(), 'headers': []})
        return await namespace['scope_overview'](request), service

    async def test_admin_selected_e_returns_only_e_data_and_options(self):
        data, service = await self.run_endpoint('scope=E')
        self.assertNotIn('error', data)
        self.assertFalse(service.get_scope_overview.call_args.kwargs['include_prepared'])
        self.assertEqual(set(data['scopes']), {'E'})
        self.assertEqual([o['value'] for o in data['scope_options']], ['E'])
        self.assertEqual(service.get_scope_overview.call_args.kwargs['scopes'], ['E'])

    async def test_engineer_profession_comes_from_account_not_query(self):
        data, service = await self.run_endpoint('scope=E&profession=暖通', ('E',),
            {'category': 'engineer', 'level': 'L4', 'specialties': ['电气']})
        self.assertEqual(set(data['scopes']), {'E'})
        self.assertEqual(service.get_scope_overview.call_args.kwargs['professions'], ('电气',))

    async def test_no_parameter_preserves_homepage_all_scope_contract(self):
        data, _ = await self.run_endpoint('')
        self.assertEqual(set(data['scopes']), {o['value'] for o in OPTIONS})

    async def test_unauthorized_scope_does_not_read_business_data(self):
        data, service = await self.run_endpoint('scope=E', allowed=('D',))
        self.assertEqual(data['status'], 403)
        service.get_scope_overview.assert_not_called()

    async def test_campus_contains_only_authorized_campus_scopes(self):
        data, _ = await self.run_endpoint('scope=CAMPUS')
        self.assertEqual(set(data['scopes']), {*'ABCDE', 'CAMPUS'})

    def test_assistant_catalog_and_scope_gate_supply_selected_e_by_default(self):
        descriptor = build_native_catalog().get('GET /api/scope-overview')
        self.assertIn('scope', descriptor['schema']['query'])
        result = scoped_operation({'api_id': descriptor['id']}, descriptor,
            {'id': 'fixture', 'is_admin': True, 'scopes': ['E'], 'allowed_scopes': list('ABCDEH')})
        self.assertEqual(result['params']['scope'], 'E')


if __name__ == '__main__':
    unittest.main()
