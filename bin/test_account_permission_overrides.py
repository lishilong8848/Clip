"""Permission-override upgrade tests for account level/role/module/scope editing."""
import copy
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch, Mock

from .test_personnel_password_login import _TempDirTestCase, PersonnelLoginHarness, _page, _user
from lan_bitable_template_portal.account_management import AccountManagement
from lan_bitable_template_portal.account_policy import CATEGORY_OPTIONS, MODULE_IDS, default_modules, resolve_access_change
from lan_bitable_template_portal.account_policy import PolicyViolation
from lan_bitable_template_portal.personnel_password_login import PasswordLoginError
from lan_bitable_template_portal.portal_auth import BUILDING_OPEN_ID_MAP, LI_SHILONG_OPEN_ID, PortalAuthManager
from lan_bitable_template_portal.portal_service import PortalError


class AccountPermissionOverrideTests(_TempDirTestCase):
    def setUp(self):
        super().setUp()
        self.h = PersonnelLoginHarness(self.root)
        self.addCleanup(self.h.close)
        self.h.auth._account_directory_provider = lambda: self.h.login.snapshot
        rows = []
        for rid, home, job in (("HM1", "H", "运维经理"), ("HM2", "H", "运维经理"),
                               ("HE1", "H", "电气专业工程师"), ("HE2", "H", "弱电专业工程师"),
                               ("HS", "H", "运维主管"), ("AS", "A", "运维主管"), ("BS", "B", "运维主管"),
                               ("AE", "A", "暖通工程师"), ("AO", "A", "值班员"), ("BE", "B", "电气工程师")):
            fields = {"姓名": "测试" + rid, "员工姓名": _user("测试" + rid, "ou_fixture" + rid),
                      "机楼/专业": [home + "楼"], "体系岗位": job, "岗位": "其他", "账号性质": "外部账号"}
            self.h.service._records["rec" + rid] = fields
            rows.append({"record_id": "rec" + rid, "fields": fields})
        self.h.service._pages = [_page(rows)]
        self.h.login.directory(force=True)
        self.manager = AccountManagement(self.h.login)

    def actor(self, rid):
        return {"open_id": "ou_fixture" + rid, "name": "测试" + rid}

    def feishu_login(self, oid, name="外部测试", auth=None):
        auth = auth or self.h.auth
        auth._account_directory_loader = self.h.login.directory
        redirect = "https://isolated.invalid/callback"
        state = "isolated-" + str(time.time_ns())
        auth._state_store.put_auth_oauth_state(auth._secret_hash(state), redirect_uri=redirect,
                                               next_path="/", expires_at=time.time() + 600)
        with patch.object(auth, "_exchange_login_code", return_value={
                "open_id": oid, "name": name, "employee_no": "fixture-001", "role": "admin",
                "scopes": ["ALL"], "modules": ["accounts"]}):
            return auth.complete_login(code="fixture", state=state, redirect_uri=redirect)[0]

    def test_feishu_external_local_only_login_grant_revoke_and_disable(self):
        auth, oid = self.h.auth, "ou_fixtureOutside"
        root = {"open_id": LI_SHILONG_OPEN_ID}
        source = copy.deepcopy(self.h.service._records)

        def account():
            rows = [item for item in self.manager.accounts(actor=root)["items"] if item["open_id"] == oid]
            self.assertEqual(len(rows), 1)
            return rows[0]

        def grant(scopes, modules):
            row = account()
            self.manager.update({"changes": [{"id": row["id"], "revision": row["revision"], "enabled": True,
                "level": "L4", "category": "other", "scopes": scopes, "modules": modules}]}, root)

        sid = self.feishu_login(oid)
        status = auth.public_status(auth.get_session(sid))
        self.assertTrue(status["logged_in"])
        self.assertTrue(status["user"]["feishu_external"])
        self.assertEqual(status["user"]["role"], "building")
        self.assertEqual(status["scope_options"], [])
        self.assertEqual(status["user"]["modules"], [])
        row = account()
        self.assertEqual((row["name"], row["employee_no"], row["record_id"], row["kind"]),
                         ("外部测试", "fixture-001", "", "feishu_external"))
        self.assertTrue(row["can_edit_access"])
        self.assertFalse(row["can_set_password"])
        self.assertNotIn(oid, [item["open_id"] for item in self.manager.accounts(actor=self.actor("AS"))["items"]])
        grant(["A"], ["maintenance"])
        saved = account()["revision"]
        self.feishu_login(oid)
        self.assertEqual(account()["revision"], saved)
        self.assertEqual(auth.session_scopes(auth.get_session(sid)), ["A"])
        self.assertEqual(auth.public_user(auth.get_session(sid))["modules"], ["maintenance"])
        grant([], [])
        self.assertEqual(auth.session_scopes(auth.get_session(sid)), [])
        self.assertEqual(auth.account_profile(oid)["modules"], [])
        row = account()
        self.manager.delete(row["id"], {"revision": row["revision"]}, root)
        self.assertIsNone(auth.get_session(sid))
        with self.assertRaises(PortalError):
            self.feishu_login(oid)
        self.assertFalse(account()["enabled"])
        self.assertEqual(self.h.service._records, source)
        self.assertEqual(self.h.service._patch_calls, 0)

    def test_external_approval_only_updates_local_permissions(self):
        oid, auth = "ou_fixtureApplicant", self.h.auth
        sid = self.feishu_login(oid)
        before = copy.deepcopy(self.h.service._records)
        request = auth.create_permission_request(open_id=oid, name="外部申请", scopes=["A"],
                                                 reason="隔离测试", approver_open_id=LI_SHILONG_OPEN_ID)
        self.assertEqual(auth.session_scopes(auth.get_session(sid)), [])
        auth.approve_permission_request(request["request_id"], updated_by=LI_SHILONG_OPEN_ID)
        self.assertEqual(auth.session_scopes(auth.get_session(sid)), ["A"])
        self.assertEqual(auth.account_profile(oid)["modules"], [])
        self.assertTrue(auth.account_profile(oid)["feishu_external"])
        self.assertEqual(self.h.service._records, before)
        self.assertEqual(self.h.service._patch_calls, 0)

    def test_feishu_external_merges_with_directory_without_duplicates_or_lost_grants(self):
        oid = "ou_fixtureJoined"
        self.feishu_login(oid)
        row = next(item for item in self.manager.accounts()["items"] if item["open_id"] == oid)
        self.manager.update({"changes": [{"id": row["id"], "revision": row["revision"], "enabled": True,
                              "scopes": ["B"], "modules": ["change"]}]}, {"open_id": LI_SHILONG_OPEN_ID})
        fields = {"姓名": "新增在岗", "员工姓名": _user("新增在岗", oid), "账号性质": "VNET",
                  "机楼/专业": ["A楼"], "体系岗位": "值班员"}
        self.h.service._records["recJoined"] = fields
        self.h.service._pages = [_page([{"record_id": key, "fields": value}
                                        for key, value in self.h.service._records.items()])]
        self.h.login.directory(force=True)
        self.feishu_login(oid)
        rows = [item for item in self.manager.accounts()["items"] if item["open_id"] == oid]
        self.assertEqual([(item["id"], item["kind"], item["scopes"], item["modules"]) for item in rows],
                         [("recJoined", "vnet", ["B"], ["change"])])
        self.assertNotIn("feishu_external", self.h.auth._permission_user(oid))
        self.feishu_login(BUILDING_OPEN_ID_MAP["A"])
        self.assertFalse(self.h.auth.account_profile(BUILDING_OPEN_ID_MAP["A"])["feishu_external"])

    def test_external_parallel_logins_survive_restart_and_cannot_restore_disabled_account(self):
        def fresh():
            auth = PortalAuthManager()
            self.addCleanup(auth.shutdown)
            self.addCleanup(auth._state_store.shutdown_write_worker)
            auth._account_directory_provider = lambda: self.h.login.snapshot
            return auth

        identities = ["ou_parallelOne", "ou_parallelTwo", "ou_parallelOne"]
        readers = [fresh() for _ in identities]
        for reader in readers:
            reader.get_permissions_payload()
        with ThreadPoolExecutor(max_workers=3) as pool:
            sessions = list(pool.map(lambda oid, reader: self.feishu_login(oid, auth=reader), identities, readers))
        restarted = fresh()
        for oid, sid in zip(identities, sessions):
            user = restarted.public_user(restarted.get_session(sid))
            self.assertEqual(user["open_id"], oid)
            self.assertTrue(user["feishu_external"])
            self.assertEqual(user["modules"], [])
        rows = [row for row in restarted.get_permissions_payload()["users"] if row["open_id"] in identities]
        self.assertEqual(len(rows), 2)
        reader = readers[0]
        self.assertTrue(reader.account_profile(identities[0])["enabled"])
        restarted.remove_permission_user(identities[0], updated_by=LI_SHILONG_OPEN_ID)
        with self.assertRaises(PortalError):
            self.feishu_login(identities[0], auth=reader)
        self.assertFalse(restarted._state_store.get_auth_permissions()["users"][identities[0]]["enabled"])
        self.assertEqual(self.h.service._patch_calls, 0)

    def item(self, rid):
        return next(item for item in self.manager.accounts()["items"] if item["id"] == "rec" + rid)

    def override_change(self, rid, **patch):
        """New-format change: only id/revision/enabled plus explicit access fields."""
        item = self.item(rid)
        data = {key: item[key] for key in ("id", "revision", "enabled")}
        return {**data, **patch}

    def duty_change(self, scope, **changes):
        item = next(row for row in self.manager.accounts()['items']
                    if row['open_id'] == BUILDING_OPEN_ID_MAP[scope])
        return {**{key: item[key] for key in ('id', 'revision', 'enabled')}, **changes}

    def test_h_duty_edit_flags_follow_actor_authority(self):
        for actor, editable in (({'open_id': LI_SHILONG_OPEN_ID}, True), (self.actor('HM1'), False)):
            row = next(row for row in self.manager.accounts(actor=actor)['items']
                       if row['open_id'] == BUILDING_OPEN_ID_MAP['H'])
            for flag in ('can_edit', 'can_edit_access', 'can_grant_l0'):
                self.assertEqual(row[flag], editable, flag)
            self.assertFalse(row['can_delete'])

    def test_all_duty_module_batch_survives_reload_and_restart(self):
        auth = self.h.auth
        result = self.manager.update({'changes': [self.duty_change(scope, modules=[])
            for scope in BUILDING_OPEN_ID_MAP]}, {'open_id': LI_SHILONG_OPEN_ID})
        self.assertEqual(result, {'changed': len(BUILDING_OPEN_ID_MAP)})
        saved = auth._state_store.get_auth_permissions()
        auth._permissions_cache = None
        restarted = PortalAuthManager()
        self.addCleanup(restarted.shutdown)
        self.addCleanup(restarted._state_store.shutdown_write_worker)
        with patch.object(restarted, '_save_permissions_locked', wraps=restarted._save_permissions_locked) as save:
            for scope, oid in BUILDING_OPEN_ID_MAP.items():
                for manager in (auth, restarted):
                    profile = manager.account_profile(oid)
                    self.assertEqual(profile['modules'], [])
                    self.assertTrue(profile['enabled'])
                    self.assertEqual(profile['home_scope'], scope)
                    self.assertEqual(profile['level'], 'L1' if scope == 'H' else 'L4')
                    self.assertFalse(profile['can_manage_accounts'])
                self.assertIn(oid, saved['users'])
            save.assert_not_called()
        self.assertEqual(restarted._state_store.get_auth_permissions(), saved)

    def test_h_duty_override_disable_and_restore_preserves_saved_grant(self):
        auth, oid = self.h.auth, BUILDING_OPEN_ID_MAP['H']
        root = {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.duty_change('H', level='L3', category='supervisor',
            scopes=['H'], modules=['maintenance', 'accounts'])]}, root)
        configured = auth._state_store.get_auth_permissions()['users'][oid]
        for enabled in (False, True):
            self.manager.update({'changes': [self.duty_change('H', enabled=enabled)]}, root)
            auth.sync_directory_permissions([{'login_ids': [oid], 'selectable': True,
                'account_nature': 'VNET', 'name': 'Synthetic duty', 'scopes': ['A'], 'position': 'manager'}])
            auth._permissions_cache = None
            restarted = PortalAuthManager()
            try:
                self.assertEqual(restarted._state_store.get_auth_permissions()['users'][oid],
                                 {**configured, 'enabled': enabled})
                profile = restarted.account_profile(oid)
                self.assertEqual((profile['level'], profile['category'], profile['home_scope']),
                                 ('L3', 'supervisor', 'H'))
                self.assertEqual(profile['scope_rules'], ['H'])
                self.assertEqual(profile['modules'], ['maintenance', 'accounts'] if enabled else [])
                self.assertEqual(profile['enabled'], enabled)
                self.assertEqual(restarted._open_id_explicitly_disabled(oid), not enabled)
            finally:
                restarted._state_store.shutdown_write_worker()
                restarted.shutdown()
        row = next(row for row in self.manager.accounts()['items'] if row['open_id'] == oid)
        self.assertEqual((row['kind'], row['own_scopes']), ('duty', ['H']))
        for operation in (lambda: self.manager.delete(row['id'], {'revision': row['revision']}, root),
                          lambda: auth.remove_permission_user(oid, updated_by=LI_SHILONG_OPEN_ID)):
            with self.assertRaises((PasswordLoginError, PortalError)):
                operation()
        self.assertEqual(auth._permission_user(oid), {**configured, 'enabled': True})

    def test_h_duty_changes_keep_hierarchy_job_scope_and_atomicity(self):
        auth = self.h.auth
        # A permitted ordinary row before the forbidden H peer must not be saved.
        before = auth._state_store.get_auth_permissions()
        with self.assertRaises(PasswordLoginError):
            self.manager.update({'changes': [self.override_change('AO', modules=[]),
                self.duty_change('H', modules=[])]}, self.actor('HM1'))
        self.assertEqual(auth._state_store.get_auth_permissions(), before)
        root = {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.duty_change('H', level='L4')]}, root)
        for actor in (self.actor('AS'), {'open_id': BUILDING_OPEN_ID_MAP['H']}):
            before = auth._state_store.get_auth_permissions()
            with self.assertRaises(PasswordLoginError):
                self.manager.update({'changes': [self.duty_change('H', level='L0')]}, actor)
            self.assertEqual(auth._state_store.get_auth_permissions(), before)
        self.manager.update({'changes': [self.duty_change('H', modules=['maintenance'])]}, self.actor('HS'))
        self.assertEqual(auth.account_profile(BUILDING_OPEN_ID_MAP['H'])['modules'], ['maintenance'])
        fixed = next(row for row in self.manager.accounts()['items'] if row['open_id'] == LI_SHILONG_OPEN_ID)
        before = auth._state_store.get_auth_permissions()
        with self.assertRaises(PasswordLoginError):
            self.manager.update({'changes': [self.duty_change('H', modules=[]),
                {**{key: fixed[key] for key in ('id', 'revision')}, 'enabled': False}]}, root)
        self.assertEqual(auth._state_store.get_auth_permissions(), before)

    def test_h_duty_l0_peer_management_keeps_self_and_fixed_superuser_protected(self):
        root = {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.duty_change('H', level='L0'),
            self.override_change('AE', level='L0')]}, root)
        self.manager.update({'changes': [self.duty_change('H', category='duty')]}, self.actor('AE'))
        h_actor = {'open_id': BUILDING_OPEN_ID_MAP['H']}
        self.manager.update({'changes': [self.override_change('AE', category='manager')]}, h_actor)
        before = self.h.auth._state_store.get_auth_permissions()
        with self.assertRaises(PasswordLoginError):
            self.manager.update({'changes': [self.duty_change('H', level='L0')]}, h_actor)
        with self.assertRaises(PasswordLoginError):
            self.manager.update({'changes': [self.duty_change('H', enabled=False)]}, self.actor('HM1'))
        self.assertFalse(self.h.auth.can_manage_account(h_actor['open_id'], LI_SHILONG_OPEN_ID, 'edit'))
        self.assertEqual(self.h.auth._state_store.get_auth_permissions(), before)

    def test_h_duty_access_request_uses_same_policy_and_persists(self):
        auth, oid = self.h.auth, BUILDING_OPEN_ID_MAP['H']
        access = {'level': 'L4', 'category': 'duty', 'scopes': ['H'], 'modules': ['maintenance']}
        result = auth.create_permission_request(open_id=oid, name='Synthetic duty', scopes=['H'],
            reason='Isolated test', approver_open_id=LI_SHILONG_OPEN_ID, requested_access=access)
        auth.approve_permission_request(result['request_id'], updated_by=LI_SHILONG_OPEN_ID)
        auth._permissions_cache = None
        self.assertEqual(auth.account_profile(oid)['level'], 'L4')
        self.assertEqual(auth.account_profile(oid)['modules'], ['maintenance'])

    def test_legacy_endpoints_cannot_reset_h_duty_override(self):
        auth, oid = self.h.auth, BUILDING_OPEN_ID_MAP['H']
        self.manager.update({'changes': [self.duty_change('H', level='L4', modules=[])]},
                            {'open_id': LI_SHILONG_OPEN_ID})
        before = auth._state_store.get_auth_permissions()
        for operation in (
            lambda: auth.upsert_permission_user(open_id=oid, role='admin', scopes=auth._admin_scopes(),
                                                updated_by=LI_SHILONG_OPEN_ID),
            lambda: auth.save_permissions_payload([{'open_id': oid, 'role': 'admin',
                'scopes': auth._admin_scopes()}], updated_by=LI_SHILONG_OPEN_ID),
            lambda: auth.bulk_merge_permission_users([{'open_id': oid, 'scopes': auth._admin_scopes()}],
                                                     updated_by=LI_SHILONG_OPEN_ID),
        ):
            with self.assertRaises(PortalError):
                operation()
            self.assertEqual(auth._state_store.get_auth_permissions(), before)
        auth.upsert_permission_user(open_id=oid, role='building', scopes=['H'],
                                    enabled=False, updated_by=LI_SHILONG_OPEN_ID)
        auth._permissions_cache = None
        self.assertEqual(auth.account_profile(oid)['level'], 'L4')
        self.assertEqual(auth._permission_user(oid), {**before['users'][oid], 'name': oid, 'enabled': False})

    def test_enabled_is_independent_of_modules_and_fails_closed_for_blocked_identity(self):
        auth, actor = self.h.auth, self.actor('AE')
        self.manager.update({'changes': [self.override_change('AE', modules=[])]},
                            {'open_id': LI_SHILONG_OPEN_ID})
        for profile in (auth.account_profile(actor['open_id']), auth.public_user({'user': actor})):
            self.assertTrue(profile['enabled'])
            self.assertEqual(profile['modules'], [])
        self.h.login.snapshot['people']['recAE'].update(selectable=False, disabled_reason='Fixture blocked')
        self.assertTrue(auth._permission_user(actor['open_id'])['enabled'])
        self.assertFalse(auth.account_profile(actor['open_id'])['enabled'])
        self.assertFalse(auth.public_user({'user': actor})['enabled'])

    def test_l2_manages_all_fixed_duties_inside_explicit_scopes_without_l0_promotion(self):
        auth, root = self.h.auth, {'open_id': LI_SHILONG_OPEN_ID}
        scopes = list(BUILDING_OPEN_ID_MAP)
        self.manager.update({'changes': [self.override_change('HE1', level='L2', scopes=scopes),
            *[self.duty_change(scope, level='L4') for scope in scopes]]}, root)
        listing = self.manager.accounts(actor=self.actor('HE1'))
        self.assertEqual({option['value'] for option in listing['level_options']}, {'L0', 'L3', 'L4'})
        for row in listing['items']:
            if row['kind'] == 'duty':
                self.assertTrue(row['can_edit_access'])
                self.assertFalse(row['can_delete'])
        changes = [self.duty_change(scope, category='duty', modules=['maintenance']) for scope in scopes]
        self.assertEqual(self.manager.update({'changes': changes}, self.actor('HE1')), {'changed': len(scopes)})
        for scope, oid in BUILDING_OPEN_ID_MAP.items():
            self.assertEqual(auth.account_profile(oid)['level'], 'L4')
            self.assertEqual(auth.account_profile(oid)['modules'], ['maintenance'])
            self.assertFalse(auth.can_manage_account(self.actor('HE1')['open_id'], oid, 'delete'))
        self.manager.update({'changes': [self.duty_change('H', level='L3')]}, self.actor('HE1'))
        self.manager.update({'changes': [self.duty_change('H', modules=['maintenance'])]}, self.actor('HE1'))
        self.assertEqual(auth.account_profile(BUILDING_OPEN_ID_MAP['H'])['level'], 'L3')
        for enabled in (False, True):
            self.manager.update({'changes': [self.duty_change('H', enabled=enabled)]}, self.actor('HE1'))
            auth._permissions_cache = None
            self.assertEqual(auth.account_profile(BUILDING_OPEN_ID_MAP['H'])['enabled'], enabled)
        restarted = PortalAuthManager()
        try:
            self.assertEqual(restarted.account_profile(BUILDING_OPEN_ID_MAP['H'])['level'], 'L3')
            self.assertEqual(restarted.account_profile(BUILDING_OPEN_ID_MAP['H'])['modules'], ['maintenance'])
        finally:
            restarted._state_store.shutdown_write_worker()
            restarted.shutdown()

    def test_scoped_lower_accounts_do_not_depend_on_job_category(self):
        auth, root = self.h.auth, {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.override_change('HE1', level='L2', scopes=['A'])]}, root)
        for actor in (self.actor('HE1'), self.actor('AS')):
            for option in CATEGORY_OPTIONS:
                with self.subTest(actor=actor, category=option['value']):
                    self.manager.update({'changes': [self.override_change('AO', category=option['value'])]}, root)
                    row = next(row for row in self.manager.accounts(actor=actor)['items'] if row['id'] == 'recAO')
                    self.assertTrue(row['can_edit_access'])
                    self.manager.update({'changes': [self.override_change('AO', level='L4',
                        category=option['value'], modules=['maintenance'])]}, actor)
                    self.assertEqual(auth.account_profile('ou_fixtureAO')['level'], 'L4')
                    self.assertEqual(auth.account_profile('ou_fixtureAO')['category'], option['value'])

    def test_scoped_management_rejects_foreign_home_or_grants_even_with_forged_new_scopes(self):
        auth, root = self.h.auth, {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.override_change('HE1', level='L2', scopes=['A']),
            self.duty_change('H', level='L4')]}, root)
        for actor in (self.actor('HE1'), self.actor('AS')):
            for change in (self.duty_change('H', enabled=False), self.duty_change('B', modules=[])):
                before = auth._state_store.get_auth_permissions()
                with self.assertRaises(PasswordLoginError):
                    self.manager.update({'changes': [self.override_change('AO', modules=[]), change]}, actor)
                self.assertEqual(auth._state_store.get_auth_permissions(), before)
            for target_scopes in (['A', 'B'], ['B']):
                self.manager.update({'changes': [self.override_change('AO', level='L4', scopes=target_scopes)]}, root)
                target = auth.account_profile('ou_fixtureAO')
                before = auth._state_store.get_auth_permissions()
                with self.assertRaises(PasswordLoginError):
                    self.manager.update({'changes': [self.override_change('AO', scopes=['A'], modules=[])]}, actor)
                with self.assertRaises(PolicyViolation):
                    resolve_access_change(auth.account_profile(actor['open_id']), target, scopes=['A'], modules=[])
                self.assertFalse(auth.can_manage_account(actor['open_id'], 'ou_fixtureAO', 'edit'))
                self.assertEqual(auth._state_store.get_auth_permissions(), before)
            self.manager.update({'changes': [self.override_change('AO', level='L4', scopes=['A'])]}, root)

    def test_l2_scoped_grants_preserve_rank_self_fixed_and_owned_module_limits(self):
        auth, root = self.h.auth, {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.duty_change('H', level='L4')]}, root)
        for level in ('L1', 'L2'):
            with self.assertRaises(PasswordLoginError):
                self.manager.update({'changes': [self.duty_change('H', level=level)]}, self.actor('HE1'))
        for rid in ('HE1', 'HE2', 'HM1'):
            with self.assertRaises(PasswordLoginError):
                self.manager.update({'changes': [self.override_change(rid, enabled=False)]}, self.actor('HE1'))
        self.assertFalse(auth.can_manage_account('ou_fixtureHE1', LI_SHILONG_OPEN_ID, 'edit'))
        self.manager.update({'changes': [self.override_change('HE1', modules=['accounts'])]}, root)
        with self.assertRaises(PasswordLoginError):
            self.manager.update({'changes': [self.duty_change('H', modules=['maintenance'])]}, self.actor('HE1'))
        self.manager.update({'changes': [self.override_change('HE1', modules=[])]}, root)
        with self.assertRaises(PolicyViolation):
            resolve_access_change(auth.account_profile('ou_fixtureHE1'),
                                  auth.account_profile(BUILDING_OPEN_ID_MAP['H']), modules=[])

    def test_l2_scoped_approval_uses_same_target_policy(self):
        auth, root = self.h.auth, {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.duty_change('H', level='L4')]}, root)
        oid, reviewer = BUILDING_OPEN_ID_MAP['H'], 'ou_fixtureHE1'
        self.assertIn(reviewer, auth.permission_approver_ids(oid))
        self.assertNotIn(reviewer, auth.permission_approver_ids(BUILDING_OPEN_ID_MAP['A']))
        result = auth.create_permission_request(open_id=oid, name='Synthetic duty', scopes=['H'],
            reason='Isolated scoped management', approver_open_id=reviewer,
            requested_access={'level': 'L4', 'category': 'duty', 'scopes': ['H'], 'modules': ['maintenance']})
        auth.approve_permission_request(result['request_id'], updated_by=reviewer)
        self.assertEqual(auth.account_profile(oid)['level'], 'L4')
        self.assertEqual(auth.account_profile(oid)['modules'], ['maintenance'])

    def test_l0_can_raise_l4_to_l1_gaining_admin_scopes_modules_and_manage(self):
        auth = self.h.auth
        admin = auth._admin_scopes()
        self.assertEqual(auth.account_profile("ou_fixtureAE")["level"], "L4")
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        self.manager.update({"changes": [
            self.override_change("AE", level="L1")
        ]}, {"open_id":LI_SHILONG_OPEN_ID})
        profile = auth.account_profile("ou_fixtureAE")
        self.assertEqual(profile["level"], "L1")
        self.assertEqual(set(profile["scope_rules"]), set(admin))
        self.assertEqual(set(profile["modules"]), {m for m in MODULE_IDS if not m.startswith("inventory_stocktake")})
        self.assertEqual(profile["role"], "admin")
        self.assertTrue(profile["can_manage_accounts"])
        self.assertTrue(auth.is_admin({"user": self.actor("AE"), "role": "building"}))
        # The upgrade is persisted and session scopes reflect the new level.
        self.assertEqual(set(auth.session_scopes({"user": self.actor("AE"), "allowed_scopes": []})), set(admin))
        # Historical pre-upgrade snapshot preserved.
        self.assertEqual(self.h.auth._state_store.get_document("account_management", "permissions_before_upgrade"), before)

    def test_l0_can_downgrade_l1_to_l4_restoring_limited_scope_and_modules(self):
        auth = self.h.auth
        self.manager.update({"changes": [self.override_change("AE", level="L1")]}, {"open_id":LI_SHILONG_OPEN_ID})
        self.manager.update({"changes": [self.override_change("AE", level="L4")]}, {"open_id":LI_SHILONG_OPEN_ID})
        profile = auth.account_profile("ou_fixtureAE")
        self.assertEqual(profile["level"], "L4")
        self.assertEqual(set(profile["scope_rules"]), {"A"})
        self.assertNotIn("accounts", profile["modules"])
        self.assertEqual(set(profile["modules"]), set(default_modules("L4")))
        self.assertEqual(profile["role"], "building")
        self.assertFalse(profile["can_manage_accounts"])
        self.assertFalse(auth.is_admin({"user": self.actor("AE"), "role": "admin"}))
        self.assertEqual(auth.session_scopes({"user": self.actor("AE"), "allowed_scopes": ["ALL"]}), ["A"])

    def test_all_existing_account_manager_levels_can_grant_l0_to_editable_targets(self):
        root = {'open_id': LI_SHILONG_OPEN_ID}
        for actor, target in ((root, 'AE'), (self.actor('HM1'), 'AE'),
                              (self.actor('HE1'), 'AE'), (self.actor('AS'), 'AO')):
            with self.subTest(actor=actor['open_id']):
                profile = self.h.auth.account_profile(actor['open_id'])
                listing = self.manager.accounts(actor=actor)
                self.assertIn('L0', {option['value'] for option in listing['level_options']})
                row = next(row for row in listing['items'] if row['id'] == 'rec' + target)
                self.assertTrue(row['can_grant_l0'])
                self.manager.update({'changes': [self.override_change(target, level='L0', role='admin',
                    modules=list(profile['modules']), scopes=list(profile['scope_rules']))]}, actor)
                granted = self.h.auth.account_profile('ou_fixture' + target)
                self.assertEqual((granted['level'], granted['role']), ('L0', 'admin'))
                self.assertTrue(granted['can_manage_accounts'])
                self.assertEqual(set(granted['scope_rules']), set(profile['scope_rules']))
                self.h.auth._permissions_cache = None
                self.assertEqual(self.h.auth.account_profile('ou_fixture' + target)['level'], 'L0')
                self.assertTrue(self.h.auth.is_admin({'user': self.actor(target), 'role': 'building'}))
                self.manager.update({'changes': [self.override_change(target, level='L4')]}, root)

    def test_l0_grant_does_not_bypass_edit_target_scope_self_or_module_checks(self):
        for actor, target in ((self.actor('AS'), 'BE'), (self.actor('HE1'), 'AO'),
                              (self.actor('HM1'), 'HM1'), (self.actor('HM1'), 'HM2'),
                              (self.actor('AO'), 'AE')):
            with self.subTest(actor=actor, target=target):
                before = copy.deepcopy(self.h.auth._load_permissions_locked())
                with self.assertRaises(PasswordLoginError):
                    self.manager.update({'changes': [self.override_change(target, level='L0')]}, actor)
                self.assertEqual(self.h.auth._load_permissions_locked(), before)
        self.manager.update({'changes': [self.override_change('AS', modules=['learning'])]}, {'open_id': LI_SHILONG_OPEN_ID})
        with self.assertRaises(PasswordLoginError):
            self.manager.update({'changes': [self.override_change('AO', level='L0')]}, self.actor('AS'))

    def test_l0_peers_edit_each_other_but_fixed_superuser_stays_locked(self):
        root = {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.override_change(key, level='L0') for key in ('AE', 'BE')]}, root)
        for actor, target in (('AE', 'BE'), ('BE', 'AE')):
            rows = self.manager.accounts(actor=self.actor(actor))['items']
            peer = next(row for row in rows if row['id'] == 'rec' + target)
            self.assertTrue(peer['can_edit_access'])
            fixed = next(row for row in rows if row['open_id'] == LI_SHILONG_OPEN_ID)
            for flag in ('can_edit', 'can_edit_access', 'can_grant_l0', 'can_delete', 'can_set_password', 'can_impersonate'):
                self.assertFalse(fixed[flag], flag)
            self.manager.update({'changes': [self.override_change(target, category='manager')]}, self.actor(actor))
            self.assertEqual(self.h.auth.account_profile('ou_fixture' + target)['category'], 'manager')
        self.assertTrue(self.h.auth.can_review_permission_request('ou_fixtureAE', 'ou_fixtureBE'))
        self.assertFalse(self.h.auth.can_review_permission_request('ou_fixtureAE', 'ou_fixtureAE'))
        self.assertFalse(self.h.auth.can_review_permission_request(LI_SHILONG_OPEN_ID, 'ou_fixtureBE'))
        self.manager.update({'changes': [self.override_change('BE', level='L1')]}, root)
        self.assertEqual(self.h.auth.account_profile('ou_fixtureBE')['level'], 'L1')

    def test_protected_identity_cannot_be_changed_by_other_l0_through_any_entry(self):
        root = {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.override_change('AE', level='L0')]}, root)
        actor = self.actor('AE')
        fixed = next(row for row in self.manager.accounts()['items'] if row['open_id'] == LI_SHILONG_OPEN_ID)
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        for operation in (
            lambda: self.manager.update({'changes': [{key: fixed[key] for key in ('id', 'revision')} | {'enabled': False, 'level': 'L4'}]}, actor),
            lambda: self.manager.delete(fixed['id'], {'revision': fixed['revision']}, actor),
        ):
            with self.assertRaises(PasswordLoginError):
                operation()
        from lan_bitable_template_portal.account_impersonation import can_impersonate
        self.assertFalse(can_impersonate(self.h.auth, actor['open_id'], LI_SHILONG_OPEN_ID))
        self.h.auth.upsert_permission_user(open_id=LI_SHILONG_OPEN_ID, name='不可改名', role='building', scopes=['A'], enabled=False, updated_by=actor['open_id'])
        with self.assertRaises(PortalError):
            self.h.auth.remove_permission_user(LI_SHILONG_OPEN_ID, updated_by=actor['open_id'])
        with self.assertRaises(PortalError):
            self.h.auth.bulk_merge_permission_users([{'open_id': LI_SHILONG_OPEN_ID, 'name': '不可改名', 'scopes': self.h.auth._admin_scopes()}])
        self.h.auth.save_permissions_payload([{'open_id': LI_SHILONG_OPEN_ID, 'name': '不可改名', 'role': 'building', 'scopes': ['A'], 'enabled': False}], updated_by=actor['open_id'])
        self.assertEqual(self.h.auth._permission_user(LI_SHILONG_OPEN_ID), before['users'][LI_SHILONG_OPEN_ID])

    def test_l0_resolver_rejects_self_even_without_http_boundary(self):
        self.manager.update({'changes': [self.override_change('AE', level='L0')]}, {'open_id': LI_SHILONG_OPEN_ID})
        profile = self.h.auth.account_profile('ou_fixtureAE')
        with self.assertRaises(PolicyViolation):
            resolve_access_change(profile, profile, level='L1')

    def test_fixed_superuser_retains_all_permissions_despite_stale_overrides(self):
        payload = self.h.auth._load_permissions_locked()
        payload['users'][LI_SHILONG_OPEN_ID].update(access_version=1, level='L4', role='building', enabled=False,
                                                   scopes=['A'], modules=[], module_access_version=1)
        self.h.auth._save_permissions_locked(payload)
        profile = self.h.auth.account_profile(LI_SHILONG_OPEN_ID)
        self.assertTrue(profile['is_fixed_superuser'])
        self.assertEqual((profile['level'], profile['role']), ('L0', 'admin'))
        self.assertEqual(set(profile['modules']), set(MODULE_IDS))
        self.assertEqual(profile['scope_rules'], self.h.auth._admin_scopes())
        self.assertEqual(self.h.auth.scopes_for_open_id(LI_SHILONG_OPEN_ID), self.h.auth._admin_scopes())
        self.assertFalse(self.h.auth._open_id_explicitly_disabled(LI_SHILONG_OPEN_ID))
        self.assertTrue(self.h.auth.is_admin({'user': {'open_id': LI_SHILONG_OPEN_ID}}))

    def test_unversioned_l0_text_does_not_grant_authority_by_itself(self):
        payload = self.h.auth._load_permissions_locked()
        payload['users']['ou_fixtureAO'].update(level='L0', role='admin')
        payload['users']['ou_fixtureAO'].pop('access_version', None)
        self.h.auth._save_permissions_locked(payload)
        self.assertEqual(self.h.auth.account_profile('ou_fixtureAO')['level'], 'L4')

    def test_promoted_l1_can_view_peer_details_without_changing_job(self):
        self.manager.update({'changes': [self.override_change('AE', level='L1')]}, {'open_id': LI_SHILONG_OPEN_ID})
        self.assertEqual(self.h.auth.account_profile('ou_fixtureAE')['category'], 'engineer')
        for category in (None, 'manager'):
            if category:
                self.manager.update({'changes': [self.override_change('AE', category=category)]}, {'open_id': LI_SHILONG_OPEN_ID})
            with self.subTest(category=category):
                rows = self.manager.accounts(actor=self.actor('AE'))['items']
                peer = next(row for row in rows if row['id'] == 'recHM1')
                self.assertEqual(peer['level'], 'L1')
                self.assertEqual(peer['name'], '测试HM1')
                for flag in ('can_edit', 'can_edit_access', 'can_delete', 'can_set_password', 'can_access_signature'):
                    self.assertFalse(peer[flag], flag)
                self.assertTrue(peer['can_impersonate'])
                self.assertNotIn('password_set', peer)
                self.assertNotIn('last_login', peer)
                self.assertNotIn(LI_SHILONG_OPEN_ID, {row['open_id'] for row in rows})
                # Refreshing the directory cannot undo the saved promotion.
                refreshed = self.manager.accounts(refresh=True, actor=self.actor('AE'))['items']
                self.assertIn('recHM1', {row['id'] for row in refreshed})

    def test_peer_details_allow_impersonation_without_mutation(self):
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        actor = self.actor('HM1')
        peer = self.item('HM2')
        for operation in (
            lambda: self.manager.update({'changes': [self.override_change('HM2', enabled=False)]}, actor),
            lambda: self.manager.password('recHM2', {'new_password': 'SyntheticPass123', 'confirm_password': 'SyntheticPass123'}, actor),
            lambda: self.manager.delete('recHM2', {'revision': peer['revision']}, actor),
        ):
            with self.assertRaises(PasswordLoginError) as error:
                operation()
            self.assertEqual(error.exception.status, 403)
        from lan_bitable_template_portal.account_impersonation import can_impersonate
        self.assertTrue(can_impersonate(self.h.auth, actor['open_id'], peer['open_id']))
        self.assertEqual(self.h.auth._load_permissions_locked(), before)

    def test_l2_l3_peers_are_selectable_without_edit_or_private_account_data(self):
        self.manager.update({'changes': [self.override_change('AO', level='L3')]}, {'open_id': LI_SHILONG_OPEN_ID})
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        for operator, target in [('HE1', 'HE2'), ('AS', 'AO')]:
            with self.subTest(operator=operator):
                rows = self.manager.accounts(actor=self.actor(operator))['items']
                peer = next(row for row in rows if row['id'] == 'rec' + target)
                self.assertTrue(peer['can_impersonate'])
                for flag in ('can_edit', 'can_edit_access', 'can_delete', 'can_set_password', 'can_access_signature', 'can_grant_l0'):
                    self.assertFalse(peer[flag], flag)
                for key in ('last_login', 'password_set', 'password', 'password_hash'):
                    self.assertNotIn(key, peer)
                for operation in (
                    lambda: self.manager.update({'changes': [self.override_change(target, enabled=False)]}, self.actor(operator)),
                    lambda: self.manager.password(peer['id'], {'new_password': 'SyntheticPass123', 'confirm_password': 'SyntheticPass123'}, self.actor(operator)),
                    lambda: self.manager.delete(peer['id'], {'revision': peer['revision']}, self.actor(operator)),
                ):
                    with self.assertRaises(PasswordLoginError) as error:
                        operation()
                    self.assertEqual(error.exception.status, 403)
        self.assertEqual(self.h.auth._load_permissions_locked(), before)
        self.assertEqual(self.manager.accounts(actor=self.actor('AE'))['items'], [])

    def test_listing_derives_each_profile_once_and_uses_one_quarantine_connection(self):
        auth = self.h.auth
        snapshot = copy.deepcopy(self.h.login.snapshot)
        permissions = auth._load_permissions_locked()
        for index in range(160):
            rid, oid = 'recLarge' + str(index), 'ou_fixtureLarge' + str(index)
            snapshot['people'][rid] = {**copy.deepcopy(snapshot['people']['recAO']),
                                       'id': rid, 'login_ids': [oid], 'name': 'fixture-' + str(index)}
            permissions['users'][oid] = copy.deepcopy(permissions['users']['ou_fixtureAO'])
        self.h.login.snapshot = snapshot
        auth._save_permissions_locked(permissions)
        identities = set(permissions['users']) | set(BUILDING_OPEN_ID_MAP.values()) | {oid for row in snapshot['people'].values() for oid in row['login_ids']}
        provider = Mock(return_value=snapshot)
        before = copy.deepcopy(permissions)
        with patch.object(auth, '_account_directory_provider', provider), \
                patch.object(auth, '_account_profile', wraps=auth._account_profile) as derive, \
                patch('lan_bitable_template_portal.portal_auth.sqlite3.connect', wraps=sqlite3.connect) as connect:
            listing = self.manager.accounts(actor={'open_id': LI_SHILONG_OPEN_ID})
            self.assertGreaterEqual(len(listing['items']), 160)
            self.assertLessEqual(derive.call_count, len(identities))
            self.assertEqual(len({call.args[0] for call in derive.call_args_list}), derive.call_count)
            reads = [call for call in connect.call_args_list if '?mode=ro' in str(call.args[0])]
            self.assertEqual(len(reads), 1)
            provider.assert_not_called()
        self.assertIsNone(auth._account_read_state())
        self.assertEqual(auth._load_permissions_locked(), before)

    def test_listing_snapshot_does_not_survive_revocation_or_errors(self):
        auth = self.h.auth
        operator, target = self.actor('HM1'), self.actor('HM2')['open_id']
        self.assertTrue(next(row for row in self.manager.accounts(actor=operator)['items'] if row['open_id'] == target)['can_impersonate'])
        permissions = auth._load_permissions_locked()
        permissions['users'][target]['enabled'] = False
        auth._save_permissions_locked(permissions)
        self.assertFalse(next(row for row in self.manager.accounts(actor=operator)['items'] if row['open_id'] == target)['can_impersonate'])
        with patch.object(auth, 'get_permissions_payload', side_effect=RuntimeError('fixture failure')):
            with self.assertRaises(RuntimeError):
                self.manager.accounts(actor=operator)
        self.assertIsNone(auth._account_read_state())
        self.assertEqual(auth.account_profile(target)['modules'], [])
        from lan_bitable_template_portal.account_impersonation import can_impersonate
        self.assertFalse(can_impersonate(auth, operator['open_id'], target))
        permissions['users'][operator['open_id']]['enabled'] = False
        auth._save_permissions_locked(permissions)
        with self.assertRaises(PasswordLoginError) as error:
            self.manager.update({'changes': [self.override_change('AO', enabled=False)]}, operator)
        self.assertEqual(error.exception.status, 403)
        self.assertTrue(auth._permission_user('ou_fixtureAO')['enabled'])

    def test_listing_rechecks_current_app_between_requests(self):
        auth, actor = self.h.auth, self.actor('HM1')
        self.assertTrue(self.manager.accounts(actor=actor)['items'])
        with patch.object(auth, 'current_feishu_app_id', return_value='fixture-different-app'):
            data = self.manager.accounts(actor=actor)
            self.assertEqual(data['items'], [])
            self.assertFalse(data['policy']['can_manage_accounts'])
            self.assertEqual(auth.directory_person(actor['open_id']), {})
        self.assertIsNone(auth._account_read_state())
        self.assertTrue(self.manager.accounts(actor=actor)['items'])

    def test_listing_keeps_automatic_hr_refresh_and_explicit_refresh(self):
        self.h.login.snapshot['loaded_at'] = 0
        page = _page([{'record_id': rid, 'fields': fields} for rid, fields in self.h.service._records.items()])
        self.h.service._pages = [copy.deepcopy(page), copy.deepcopy(page)]
        with patch.object(self.h.service, '_request_payload', wraps=self.h.service._request_payload) as remote:
            self.manager.accounts(actor=self.actor('HM1'))
            self.assertGreater(remote.call_count, 0)
            remote.reset_mock()
            self.manager.accounts(actor=self.actor('HM1'))
            remote.assert_not_called()
            self.manager.accounts(refresh=True, actor=self.actor('HM1'))
            self.assertGreater(remote.call_count, 0)

    def test_l1_peer_visibility_is_removed_after_downgrade_or_module_revocation(self):
        root = {'open_id': LI_SHILONG_OPEN_ID}
        self.manager.update({'changes': [self.override_change('AE', level='L1')]}, root)
        self.assertIn('recHM1', {row['id'] for row in self.manager.accounts(actor=self.actor('AE'))['items']})
        self.manager.update({'changes': [self.override_change('AE', level='L3')]}, root)
        self.assertNotIn('recHM1', {row['id'] for row in self.manager.accounts(actor=self.actor('AE'))['items']})
        self.manager.update({'changes': [self.override_change('AE', level='L1', modules=['learning'])]}, root)
        self.assertFalse(self.h.auth.account_profile('ou_fixtureAE')['can_manage_accounts'])
        self.assertEqual(self.manager.accounts(actor=self.actor('AE'))['items'], [])

    def test_l2_cannot_promote_to_l1_or_l3_and_no_partial_write(self):
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        # L2 may never hand out a higher (L1/L3) level, nor even override an L4
        # target's access (it only does base edit/enable).
        for target_level in ("L1", "L3"):
            with self.assertRaises(PasswordLoginError):
                self.manager.update(
                    {"changes": [self.override_change("AE", level=target_level)]},
                    self.actor("HE1"))
        self.assertEqual(self.h.auth._load_permissions_locked(), before)
        self.assertEqual(self.h.auth.account_profile("ou_fixtureAE")["level"], "L4")
        self.assertEqual(set(self.h.auth.account_profile("ou_fixtureAE")["scope_rules"]), {"A"})

    def test_l3_cannot_grant_outside_building(self):
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        with self.assertRaises(PasswordLoginError):
            self.manager.update({"changes": [self.override_change("BE", enabled=False)]}, self.actor("AS"))
        self.assertEqual(self.h.auth._load_permissions_locked(), before)
        self.assertTrue(self.h.auth._open_id_explicitly_disabled("ou_fixtureBE") is False)

    def test_unknown_scope_and_implicit_outside_scope_are_rejected(self):
        auth=self.h.auth
        with self.assertRaises(PolicyViolation):
            resolve_access_change(auth.account_profile(LI_SHILONG_OPEN_ID),auth.account_profile('ou_fixtureAO'),scopes=['A','NOT_A_BUILDING'])
        target={**auth.account_profile('ou_fixtureAO'),'scope_rules':['A','B']}
        with self.assertRaises(PolicyViolation):
            resolve_access_change(auth.account_profile('ou_fixtureAS'),target,modules=['learning'])

    def test_password_rechecks_actor_after_directory_fetch(self):
        original=self.h.login.record
        def fetched(rid):
            row=original(rid)
            payload=self.h.auth._load_permissions_locked()
            payload['users']['ou_fixtureHM1']['enabled']=False
            self.h.auth._save_permissions_locked(payload)
            return row
        with patch.object(self.h.login,'record',side_effect=fetched),patch.object(self.h.login,'save_password') as save:
            with self.assertRaises(PasswordLoginError):
                self.manager.password('recAO',{'new_password':'A-test-pass123!','confirm_password':'A-test-pass123!'},self.actor('HM1'))
            save.assert_not_called()

    def test_delete_rechecks_target_level_inside_write_lock(self):
        item=self.item('AO');original=self.manager.check
        def changed(actor,target,action):
            result=original(actor,target,action)
            payload=self.h.auth._load_permissions_locked()
            payload['users']['ou_fixtureAO'].update(access_version=1,level='L1',category='manager',modules=list(MODULE_IDS))
            self.h.auth._save_permissions_locked(payload)
            return result
        with patch.object(self.manager,'check',side_effect=changed),self.assertRaises(PasswordLoginError):
            self.manager.delete('recAO',{'revision':item['revision']},self.actor('HM1'))
        self.assertTrue(self.h.auth._permission_user('ou_fixtureAO')['enabled'])

    def test_audit_redacts_peer_and_other_building_changes(self):
        self.h.auth._state_store.record_business_operation_audit(domain='accounts',action='permissions',status='success',
            metadata={'changes':[{'open_id':'ou_fixtureAO','name':'A人员'},{'open_id':'ou_fixtureHM2','name':'同级经理'},{'open_id':'ou_fixtureBE','name':'B人员'}]})
        l1=self.manager.audit(self.actor('HM1'))
        self.assertEqual([row['open_id'] for row in l1[0]['metadata']['changes']],['ou_fixtureAO','ou_fixtureBE'])
        l3=self.manager.audit(self.actor('AS'))
        self.assertEqual([row['open_id'] for row in l3[0]['metadata']['changes']],['ou_fixtureAO'])

    def test_legacy_dirty_grants_never_become_new_authority(self):
        auth = self.h.auth
        payload = auth._load_permissions_locked()
        payload["users"]["ou_fixtureAO"] = {
            "name": "测试AO", "role": "admin", "scopes": auth._admin_scopes(),
            "enabled": True, "locked": False,
        }
        auth._save_permissions_locked(payload)
        # A legacy dirty record without access_version must NOT become admin.
        self.assertEqual(auth.account_profile("ou_fixtureAO")["level"], "L4")
        self.assertEqual(set(auth.account_profile("ou_fixtureAO")["scope_rules"]), {"A"})
        self.assertFalse(auth.is_admin({"user": self.actor("AO"), "role": "admin"}))
        # A new-format migration seeds explicit modules only from the HR profile.
        self.manager.update({"changes": [
            self.override_change("AO", level="L4", modules=["maintenance", "daily"])
        ]}, self.actor("HM1"))
        stored = auth._load_permissions_locked()["users"]["ou_fixtureAO"]
        self.assertEqual(stored["access_version"], 1)
        self.assertEqual(set(stored["modules"]), {"maintenance", "daily"})
        self.assertEqual(set(auth.account_profile("ou_fixtureAO")["scope_rules"]), {"A"})
        self.assertFalse(auth.is_admin({"user": self.actor("AO"), "role": "admin"}))

    def test_sync_preserves_manual_override_and_still_blocks_departure(self):
        auth = self.h.auth
        self.manager.update({"changes": [self.override_change("AE", level="L3", modules=["maintenance"])]}, self.actor("HM1"))
        person = self.h.login.snapshot["people"]["recAE"]
        auth.sync_directory_permissions([person], on_login=True)
        profile = auth.account_profile("ou_fixtureAE")
        self.assertEqual(profile["level"], "L3")
        self.assertEqual(profile["modules"], ["maintenance"])
        self.assertEqual(set(profile["scope_rules"]), {"A"})
        # Departure still fails closed regardless of the manual override.
        person.update(inactive=True, selectable=False, disabled_reason="已离职")
        auth._account_index_cache = (None, {})
        self.assertEqual(auth.scopes_for_open_id("ou_fixtureAE"), [])
        self.assertFalse(auth.account_profile("ou_fixtureAE")["can_manage_accounts"])

    def test_runtime_revision_protection_and_fixed_accounts(self):
        item = self.item("AE")
        self.manager.update({"changes": [self.override_change("AE", level="L4")]}, self.actor("HM1"))
        with self.assertRaisesRegex(PasswordLoginError, "已变化"):
            # Re-submit the stale revision.
            stale = {**self.override_change("AE", level="L4"), "revision": item["revision"]}
            self.manager.update({"changes": [stale]}, self.actor("HM1"))
        # H fixed duty maintains L1 and cannot be modified by a manager.
        h_duty = next(item for item in self.manager.accounts()["items"]
                      if item["kind"] == "duty" and item["own_scopes"] == ["H"])
        duty_change = {key: h_duty[key] for key in ("id", "revision", "enabled")}
        with self.assertRaises(PasswordLoginError):
            self.manager.update({"changes": [{**duty_change, "level": "L4"}]}, self.actor("HM1"))
        self.assertEqual(self.h.auth.account_profile(BUILDING_OPEN_ID_MAP["H"])["level"], "L1")
        # Li (L0) is fixed and cannot be downgraded.
        li = next(item for item in self.manager.accounts()["items"] if item["open_id"] == LI_SHILONG_OPEN_ID)
        li_change = {key: li[key] for key in ("id", "revision", "enabled")}
        with self.assertRaisesRegex(PasswordLoginError, "固定管理员"):
            self.manager.update({"changes": [{**li_change, "level": "L4"}]}, self.actor("HM1"))
        self.assertEqual(self.h.auth.account_profile(LI_SHILONG_OPEN_ID)["level"], "L0")

    def test_account_listing_exposes_new_fields(self):
        listing = self.manager.accounts(actor=self.actor("HM1"))
        self.assertIn("module_options", listing)
        self.assertIn("level_options", listing)
        self.assertIn("category_options", listing)
        self.assertTrue(listing["module_options"])
        levels = {opt["value"] for opt in listing["level_options"]}
        self.assertNotIn("L1", levels)
        self.assertIn("L4", levels)
        for item in listing["items"]:
            self.assertIn("modules", item)
            self.assertIn("can_edit_access", item)
        # L2 can configure lower accounts in scope; foreign engineers retain base editing.
        l2_listing = self.manager.accounts(actor=self.actor("HE1"))
        self.assertEqual({opt["value"] for opt in l2_listing["level_options"]}, {'L0', 'L3', 'L4'})
        self.assertEqual({opt["value"] for opt in l2_listing["category_options"]}, {opt['value'] for opt in CATEGORY_OPTIONS})
        self.assertTrue(all(item["can_edit"] for item in l2_listing["items"] if item['level'] == 'L4' and item['category'] == 'engineer'))
        self.assertTrue(all(not item['can_edit'] for item in l2_listing['items'] if item['level'] == 'L2'))
        for item in l2_listing['items']:
            self.assertEqual(item['can_edit_access'], item['id'] == 'recHS')

    def test_l4_cannot_receive_accounts_module(self):
        with self.assertRaises(PasswordLoginError):
            self.manager.update({"changes": [
                self.override_change("AE", level="L4", modules=["maintenance", "accounts"])
            ]}, self.actor("HM1"))

    def test_same_level_and_higher_accounts_are_not_editable_through_any_entry(self):
        actor=self.actor('HM1');before=copy.deepcopy(self.h.auth._load_permissions_locked())
        for target in ('HM2','HM1'):
            with self.assertRaises(PasswordLoginError):
                self.manager.update({'changes':[self.override_change(target,enabled=False)]},actor)
        with self.assertRaises(PasswordLoginError):
            self.manager.update({'changes':[self.override_change('AE',level='L1')]},actor)
        with self.assertRaises(PortalError):
            self.h.auth.upsert_permission_user(open_id='ou_fixtureHM2',role='admin',scopes=self.h.auth._admin_scopes(),enabled=False,updated_by=actor['open_id'])
        listing=self.manager.accounts(actor=actor)
        peer = next(item for item in listing['items'] if item['open_id'] == 'ou_fixtureHM2')
        self.assertFalse(peer['can_edit_access']); self.assertFalse(peer['can_edit'])
        mine=next(item for item in listing['items'] if item['is_self'])
        self.assertFalse(mine['can_edit_access']);self.assertFalse(mine['can_edit'])
        self.assertEqual(self.h.auth._load_permissions_locked(),before)

    def test_self_access_request_requires_superior_and_preserves_proposed_scope(self):
        auth=self.h.auth;person='ou_fixtureAE';superior='ou_fixtureAS'
        access={'level':'L4','category':'engineer','scopes':['A'],'modules':['maintenance','learning']}
        self.assertIn(superior,auth.permission_approver_ids(person))
        self.assertNotIn('ou_fixtureBE',auth.permission_approver_ids(person))
        result=auth.create_permission_request(open_id=person,name='测试AE',scopes=['A'],reason='测试申请',approver_open_id=superior,requested_access=access)
        before=copy.deepcopy(auth._load_permissions_locked())
        with self.assertRaises(PortalError):auth.approve_permission_request(result['request_id'],updated_by=person)
        self.assertEqual(auth._load_permissions_locked(),before)
        auth.approve_permission_request(result['request_id'],updated_by=superior)
        self.assertEqual(auth.account_profile(person)['modules'],['maintenance','learning'])
        self.assertEqual(auth.account_profile(person)['scope_rules'],['A'])

    def test_pending_access_request_never_overwrites_newer_permission_edit(self):
        auth=self.h.auth
        result=auth.create_permission_request(open_id='ou_fixtureAE',name='测试AE',reason='隔离申请',approver_open_id='ou_fixtureHM1',
            requested_access={'level':'L3','category':'supervisor','scopes':['A'],'modules':['maintenance']})
        self.manager.update({'changes':[self.override_change('AE',modules=['learning'])]},self.actor('HM1'))
        before=copy.deepcopy(auth._load_permissions_locked())
        with self.assertRaisesRegex(PortalError,'权限已变化'):
            auth.approve_permission_request(result['request_id'],updated_by='ou_fixtureHM1')
        self.assertEqual(auth._load_permissions_locked(),before)

    def test_persistence_survives_cache_reload(self):
        self.manager.update({"changes": [self.override_change("AE", level="L2", modules=["engineer_mop"])]}, self.actor("HM1"))
        # Force the 5-second permission cache to reload from the persisted store.
        self.h.auth._permissions_cache = None
        self.h.auth._permissions_cache_until = 0.0
        self.assertEqual(self.h.auth.account_profile("ou_fixtureAE")["level"], "L2")
        self.assertEqual(self.h.auth.account_profile("ou_fixtureAE")["modules"], ["engineer_mop"])
        stored = self.h.auth._state_store.get_auth_permissions()["users"]["ou_fixtureAE"]
        self.assertEqual(stored["access_version"], 1)

    def test_sync_materializes_legacy_modules_in_store_without_access_version(self):
        """HR sync actually writes the old valid identity's modules to the store."""
        auth = self.h.auth
        stored = auth._load_permissions_locked()["users"]["ou_fixtureAE"]
        # The legacy L4 engineer was materialized with an explicit module set...
        self.assertEqual(stored.get("module_access_version"), 1)
        self.assertNotIn("access_version", stored)  # dirty role/scopes NOT promoted
        self.assertEqual(set(stored["modules"]), set(default_modules("L4")))
        # ...and the real store value is what the profile derives from.
        self.assertEqual(set(auth.account_profile("ou_fixtureAE")["modules"]), set(default_modules("L4")))
        self.assertEqual(auth.account_profile("ou_fixtureAE")["level"], "L4")

    def test_l2_cross_building_base_edit_but_no_override(self):
        """L2 (H engineer) can base-edit/enable a building-A engineer across floors."""
        auth = self.h.auth
        change = {**{k: self.item("AE")[k] for k in ("id", "revision", "role", "scopes", "enabled")},
                  "enabled": False}
        self.manager.update({"changes": [change]}, self.actor("HE1"))
        self.assertTrue(auth._open_id_explicitly_disabled("ou_fixtureAE"))
        # It must still be rejected from granting a higher L3 to that target.
        before = copy.deepcopy(auth._load_permissions_locked())
        with self.assertRaises(PasswordLoginError):
            self.manager.update({"changes": [self.override_change("AE", level="L3")]}, self.actor("HE1"))
        self.assertEqual(auth._load_permissions_locked(), before)

    def test_l0_can_grant_l4_multiple_buildings_a_and_b(self):
        """L0/L1 may hand a base account A+B across buildings."""
        auth = self.h.auth
        self.manager.update({"changes": [self.override_change("AE", level="L4", scopes=["A", "B"])]},
                            self.actor("HM1"))
        profile = auth.account_profile("ou_fixtureAE")
        self.assertEqual(profile["level"], "L4")
        self.assertEqual(set(profile["scope_rules"]), {"A", "B"})
        self.assertFalse(profile["can_manage_accounts"])

    def test_empty_modules_revocation_is_preserved(self):
        auth = self.h.auth
        self.manager.update({"changes": [self.override_change("AE", level="L4", modules=[])]},
                            self.actor("HM1"))
        stored = auth._load_permissions_locked()["users"]["ou_fixtureAE"]
        self.assertEqual(stored["access_version"], 1)
        self.assertEqual(stored["modules"], [])
        self.assertEqual(auth.account_profile("ou_fixtureAE")["modules"], [])

    def test_can_manage_accounts_requires_accounts_module(self):
        auth = self.h.auth
        # L0 raises AE to L2 but explicitly withholds the accounts module.
        self.manager.update({"changes": [
            self.override_change("AE", level="L2", modules=["maintenance", "change"])]},
            self.actor("HM1"))
        profile = auth.account_profile("ou_fixtureAE")
        self.assertEqual(profile["level"], "L2")
        self.assertEqual(profile["modules"], ["maintenance", "change"])
        self.assertFalse(profile["can_manage_accounts"])
        # Adding the accounts module back restores account management ability.
        self.manager.update({"changes": [
            self.override_change("AE", level="L2",
                                 modules=["maintenance", "change", "accounts"])]},
            self.actor("HM1"))
        self.assertTrue(auth.account_profile("ou_fixtureAE")["can_manage_accounts"])

    def test_unknown_or_disabled_identity_gets_no_default_modules(self):
        auth = self.h.auth
        # Identity absent from the directory must not inherit default modules.
        unknown = auth.account_profile("ou_unknown")
        self.assertFalse(unknown["enabled"])
        self.assertEqual(unknown["modules"], [])
        self.assertFalse(unknown["can_manage_accounts"])
        # A disabled known identity also fails closed for modules.
        self.manager.update({"changes": [
            {**{k: self.item("AE")[k] for k in ("id", "revision", "role", "scopes", "enabled")},
             "enabled": False}]}, self.actor("HM1"))
        disabled = auth.account_profile("ou_fixtureAE")
        self.assertFalse(disabled["enabled"])
        self.assertEqual(disabled["modules"], [])
        self.assertFalse(disabled["can_manage_accounts"])

    def test_old_format_payload_still_rejects_role_escalation(self):
        # Old role/scopes/enabled-only format keeps HR read-only.
        with self.assertRaisesRegex(PasswordLoginError, "不能单独更改或跨楼授权"):
            self.manager.update({"changes": [
                {**{k: self.item("AE")[k] for k in ("id", "revision", "role", "scopes", "enabled")},
                 "role": "admin", "scopes": ["ALL"]}
            ]}, self.actor("HM1"))

    def test_l2_cannot_change_peer_modules_even_with_forged_payload(self):
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        with self.assertRaises(PasswordLoginError):
            self.manager.update({"changes": [self.override_change("HE2", level="L2", modules=["accounts"])]}, self.actor("HE1"))
        self.assertEqual(self.h.auth._load_permissions_locked(), before)

    def test_disabled_manager_loses_modules_and_guest_still_has_cabinet(self):
        self.manager.update({"changes": [self.override_change("HM2", enabled=False)]}, {"open_id":LI_SHILONG_OPEN_ID})
        self.assertEqual(self.h.auth.account_profile("ou_fixtureHM2")["modules"], [])
        guest = {"role": "guest", "user": {"open_id": "guest_fixture"}}
        self.assertEqual(self.h.auth.public_user(guest)["modules"], ["cabinet"])

    def test_assignable_l1_honors_checked_modules_without_losing_business_level(self):
        self.manager.update({"changes": [self.override_change("AE", level="L1", modules=["maintenance"])]}, {"open_id":LI_SHILONG_OPEN_ID})
        profile = self.h.auth.account_profile("ou_fixtureAE")
        self.assertEqual(profile["level"], "L1")
        self.assertEqual(profile["modules"], ["maintenance"])
        self.assertFalse(profile["can_manage_accounts"])
        self.assertTrue(self.h.auth.is_admin({"user": self.actor("AE")}))
        self.h.auth.sync_directory_permissions([self.h.login.snapshot["people"]["recAE"]])
        self.assertEqual(self.h.auth.account_profile("ou_fixtureAE")["modules"], ["maintenance"])

    def test_restricted_manager_cannot_grant_unowned_defaults_by_omitting_modules(self):
        self.manager.update({"changes": [self.override_change("AE", level="L1", modules=["accounts", "maintenance"])]}, {"open_id":LI_SHILONG_OPEN_ID})
        profile = self.h.auth.account_profile('ou_fixtureAE')
        self.assertEqual(profile['level'], 'L1')
        self.assertEqual(set(profile['modules']), {'accounts', 'maintenance'})
        change = self.override_change("BE", level="L1")
        # Compare committed snapshots, not cache-only updated_by metadata that SQLite omits.
        self.h.auth._permissions_cache_until = 0.0
        before = copy.deepcopy(self.h.auth._load_permissions_locked())
        persisted_before = self.h.auth._state_store.get_auth_permissions()
        self.assertEqual(persisted_before, before)
        for reload_cache in (False, True):
            with self.subTest(reload_cache=reload_cache):
                if reload_cache:
                    self.h.auth._permissions_cache_until = 0.0
                with patch.object(self.h.auth, '_save_permissions_locked',
                                  wraps=self.h.auth._save_permissions_locked) as save:
                    with self.assertRaises(PasswordLoginError):
                        self.manager.update({"changes": [change]}, self.actor("AE"))
                    save.assert_not_called()
                self.assertEqual(self.h.auth._load_permissions_locked(), before)
                self.assertEqual(self.h.auth._state_store.get_auth_permissions(), persisted_before)
