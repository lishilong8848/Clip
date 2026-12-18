"""Module-only batches against real account policy and isolated SQLite."""
import copy
from unittest.mock import patch

from .test_personnel_password_login import _TempDirTestCase, PersonnelLoginHarness, _page, _user
from lan_bitable_template_portal.account_management import AccountManagement
from lan_bitable_template_portal.personnel_password_login import PasswordLoginError
from lan_bitable_template_portal.portal_auth import LI_SHILONG_OPEN_ID


class AccountBulkModuleTests(_TempDirTestCase):
    def setUp(self):
        super().setUp()
        self.h = PersonnelLoginHarness(self.root)
        self.addCleanup(self.h.close)
        rows = []
        for key, home, job in (("A", "A", "值班员"), ("B", "B", "值班员"),
                               ("AS", "A", "运维主管"), ("HM", "H", "运维经理"),
                               ("HM2", "H", "运维经理"), ("HE", "H", "电气工程师")):
            fields = {"姓名": "隔离" + key, "员工姓名": _user("隔离" + key, "ou_bulk" + key),
                      "机楼/专业": home + "楼", "体系岗位": job, "账号性质": "外部账号"}
            self.h.service._records["rec" + key] = fields
            rows.append({"record_id": "rec" + key, "fields": fields})
        self.h.service._pages = [_page(rows)]
        self.h.login.directory(force=True)
        self.manager = AccountManagement(self.h.login)
        self.actor = {"open_id": LI_SHILONG_OPEN_ID, "name": "隔离管理员"}
        for key in ("A", "B", "AS", "HM", "HM2", "HE"):
            self.manager.update({"changes": [self.change(key, ["maintenance", "knowledge", "event", "accounts"]
                if key in {"AS", "HM", "HM2", "HE"} else ["maintenance", "knowledge", "event"])]}, self.actor)

    def item(self, key):
        return next(item for item in self.manager.accounts()["items"] if item["id"] == "rec" + key)

    def change(self, key, modules):
        item = self.item(key)
        return {"id": item["id"], "revision": item["revision"], "enabled": item["enabled"], "modules": modules}

    def persisted(self):
        # Read SQLite, not the expiring cache with its unsaved updated_by metadata.
        return self.h.auth._state_store.get_auth_permissions()

    def assert_rejected_atomically(self, changes, actor=None, message=None):
        before = self.persisted()
        with patch.object(self.h.auth, "_save_permissions_locked", wraps=self.h.auth._save_permissions_locked) as save:
            with self.assertRaises(PasswordLoginError) as raised:
                self.manager.update({"changes": changes}, actor or self.actor)
            save.assert_not_called()
        if message:
            self.assertIn(message, str(raised.exception))
        self.assertEqual(self.persisted(), before)

    def test_editor_default_modules_follow_server_level_and_actor(self):
        from lan_bitable_template_portal.account_policy import default_modules
        for actor in (self.actor, {"open_id": "ou_bulkAS"}):
            data = self.manager.accounts(actor=actor)
            self.assertEqual(set(data['module_defaults']), {opt['value'] for opt in data['level_options']})
            for level, defaults in data['module_defaults'].items():
                self.assertEqual(defaults, [m for m in default_modules(level) if m in data['policy']['modules']])
                if level != 'L0':
                    self.assertFalse(any(m.startswith('inventory_stocktake') for m in defaults))
                if level not in ('L0','L1'):
                    self.assertNotIn('notice_time_edit', defaults)
                    self.assertNotIn('dingtalk_sync', defaults)

    def test_existing_supervisor_login_grants_match_account_directory_after_bulk_update(self):
        from lan_bitable_template_portal.module_access import allowed_modules
        oid = 'ou_bulkAS'
        sessions = [{'user': {'open_id': oid}, 'source': source}
                    for source in ('feishu', 'personnel_password')]
        original = self.item('AS')['modules']
        self.assertNotIn('notice_timeline', original)
        change = self.change('AS', ['notice_timeline', 'notice_time_edit'])
        change['add_modules'] = change.pop('modules')
        self.assertEqual(self.manager.update({'changes': [change]}, self.actor), {'changed': 1})
        for session in sessions:
            user = self.h.auth.public_user(session)
            self.assertEqual(user['level'], 'L3')
            self.assertEqual(user['modules'], self.item('AS')['modules'])
            self.assertEqual(set(user['modules']), allowed_modules(self.h.auth, session))
            self.assertTrue({'notice_timeline', 'notice_time_edit'} <= set(user['modules']))
        self.manager.update({'changes': [self.change('AS', original)]}, self.actor)
        for session in sessions:
            self.assertEqual(self.h.auth.public_user(session)['modules'], original)
            self.assertEqual(allowed_modules(self.h.auth, session), set(original))

    def test_add_remove_preserves_other_modules_and_account_data_with_one_save(self):
        # Distinct existing grants must survive module-only edits.
        self.manager.update({"changes": [self.change("B", ["learning", "knowledge"])]}, self.actor)
        self.h.login.store.put_document("fixture_history", "business", {"keep": "history"})
        self.h.login.store.put_document("fixture_signature", "signature", {"keep": "signature"})
        roster = copy.deepcopy(self.h.login.snapshot)
        for mode in ("add", "remove"):
            before = self.persisted()
            changes = []
            for key in ("A", "B"):
                original = self.item(key)["modules"]
                modules = list(dict.fromkeys(original + ["water", "change"])) if mode == "add" else [m for m in original if m not in {"water", "change"}]
                changes.append(self.change(key, modules))
            with patch.object(self.h.auth, "_save_permissions_locked", wraps=self.h.auth._save_permissions_locked) as save:
                result = self.manager.update({"changes": changes}, self.actor)
                self.assertEqual(result, {"changed": 2})
                self.assertEqual(save.call_count, 1)
            after = self.persisted()
            for oid, config in before["users"].items():
                if oid in {"ou_bulkA", "ou_bulkB"}:
                    self.assertEqual({k: v for k, v in after["users"][oid].items() if k != "modules"},
                                     {k: v for k, v in config.items() if k != "modules"})
                else:
                    self.assertEqual(after["users"][oid], config)
            for change in changes:
                key = change["id"][3:]
                self.assertEqual(self.item(key)["modules"], change["modules"])
            self.assertEqual(self.h.login.snapshot, roster)
            self.assertEqual(self.h.login.store.get_document("fixture_history", "business"), {"keep": "history"})
            self.assertEqual(self.h.login.store.get_document("fixture_signature", "signature"), {"keep": "signature"})
        self.assertEqual(self.h.service._patch_calls, 0)
        audits = self.h.login.store.list_business_operation_audits(domain="accounts", limit=100)
        self.assertTrue(any(row["status"] == "success" and len(row["metadata"].get("changes", [])) == 2 for row in audits))

    def test_stale_second_revision_rolls_back_first_change(self):
        stale = self.change("B", ["water"])
        self.manager.update({"changes": [self.change("B", ["learning"])]}, self.actor)
        self.assert_rejected_atomically([self.change("A", ["change"]), stale], message="已变化")

    def test_permission_first_addition_preserves_grants_the_supervisor_cannot_edit(self):
        self.manager.update({"changes": [self.change("AS", ["maintenance", "accounts", "daily"])]}, self.actor)
        actor = {"open_id": "ou_bulkAS"}
        first = self.change("A", ["daily"])
        first["add_modules"] = first.pop("modules")
        foreign = self.change("B", ["daily"])
        foreign["add_modules"] = foreign.pop("modules")
        self.assert_rejected_atomically([first, foreign], actor)
        self.assert_rejected_atomically([{**first, "add_modules": ["water"]}], actor, "自己没有的模块")
        before = self.persisted()["users"]["ou_bulkA"]
        self.assertEqual(self.manager.update({"changes": [first]}, actor), {"changed": 1})
        self.assertEqual(self.persisted()["users"]["ou_bulkA"],
                         {**before, "modules": [*before["modules"], "daily"]})
        self.assert_rejected_atomically([first], actor, "已变化")

    def test_permission_first_batch_uses_individual_module_deltas_and_audits_effective_grants(self):
        first = self.change("A", ["daily", "tool_management"])
        first["add_modules"] = first.pop("modules")
        second = self.change("B", ["tool_management", "water"])
        second["add_modules"] = second.pop("modules")
        self.assert_rejected_atomically([first, {**second, "add_modules": ["zhihang_data"]}], message="系统运维权限")
        self.assert_rejected_atomically([first, {**second, "add_modules": ["accounts"]}], message="L4")
        before = {key: self.item(key)["modules"] for key in ("A", "B")}
        self.assertEqual(self.manager.update({"changes": [first, second]}, self.actor), {"changed": 2})
        for key, payload in (("A", first), ("B", second)):
            self.assertEqual(self.item(key)["modules"], [*before[key], *payload["add_modules"]])
        audits = self.h.login.store.list_business_operation_audits(domain="accounts", limit=100)
        audit = next(row for row in audits if row["status"] == "success" and len(row["metadata"].get("changes", [])) == 2)
        for key, change in zip(("A", "B"), audit["metadata"]["changes"]):
            self.assertEqual(change["before"]["modules"], before[key])
            self.assertEqual(change["after"]["modules"], self.item(key)["modules"])

    def test_tool_access_is_independent_and_revocation_survives_legacy_migration(self):
        import asyncio
        from starlette.requests import Request
        from lan_bitable_template_portal.module_access import module_denial
        from lan_bitable_template_portal.risk_inspection_routes import tool_management_access
        from types import SimpleNamespace
        from unittest.mock import Mock

        def tools_for(open_id, _name):
            return {**self.h.auth.account_profile(open_id), "id": "recA"}

        service = Mock(side_effect=RuntimeError('tool storage unavailable'))
        runtime = SimpleNamespace(tool_management=service, risk_inspection_actor=tools_for)
        user = {"open_id": "ou_bulkA", "name": "隔离A"}
        session = {"user": user, "role": "building"}
        runtime.auth_manager = self.h.auth
        controller = SimpleNamespace(_current_session=lambda _:session)

        def denied(path, method="GET", query=b""):
            request = Request({'type':'http','path':path,'query_string':query,'headers':[],
                               'method':method,'scheme':'http','server':('testserver',80)})
            result = asyncio.run(module_denial(request, controller, runtime))
            return result is not None and result.status_code == 403

        self.assertFalse(tool_management_access(runtime, session, user))
        self.manager.update({"changes": [self.change("A", ["risk_inspection"])]}, self.actor)
        self.assertFalse(tool_management_access(runtime, session, user))
        self.assertTrue(denied('/api/tool-self-check/workspace/open', 'POST'))
        self.assertFalse(denied('/api/risk-inspections/people'))

        legacy = self.persisted()
        legacy['users']['ou_bulkA'].pop('module_grants_version')
        self.h.auth._save_permissions_locked(legacy)
        self.assertTrue(tool_management_access(runtime, session, user))
        self.manager.update({"changes": [self.change("A", ["risk_inspection"])]}, self.actor)
        self.h.auth._permissions_cache = None
        self.assertFalse(tool_management_access(runtime, session, user))
        self.assertTrue(denied('/risk-inspections', query=b'view=tool-self-check'))

        self.manager.update({"changes": [self.change("A", [])]}, self.actor)
        changes = []
        for key in ('A','B'):
            grant = self.change(key, ['tool_management'])
            grant['add_modules'] = grant.pop('modules')
            changes.append(grant)
        self.manager.update({"changes": changes}, self.actor)
        self.assertEqual(self.item("A")["modules"], ["tool_management"])
        self.assertFalse(denied('/api/tool-self-check/workspace/inventory'))
        self.assertFalse(denied('/risk-inspections', query=b'view=tool-self-check'))
        self.assertTrue(denied('/api/risk-inspections/people'))
        self.assertTrue(tool_management_access(runtime, session, user))
        self.assertFalse(user["tool_management_full_access"])
        self.assertEqual(self.item("A")["scopes"], ["A"])
        self.manager.update({"changes": [self.change("A", ["maintenance"])]}, self.actor)
        self.assertFalse(tool_management_access(runtime, session, user))
        service.assert_not_called()

    def test_verified_legacy_tool_special_grant_can_also_be_revoked(self):
        snapshot = self.h.login.snapshot
        snapshot['people']['recA']['name'] = '刘小杏'
        self.h.auth._account_index_cache = (None, {})
        legacy = self.persisted()
        before = legacy['users']['ou_bulkA']
        before['modules'] = []
        before.pop('module_grants_version')
        self.h.auth._save_permissions_locked(legacy)
        self.assertEqual(self.h.auth.account_profile('ou_bulkA')['modules'], ['tool_management'])
        self.manager.update({"changes": [self.change("A", [])]}, self.actor)
        self.h.auth._permissions_cache = None
        self.assertEqual(self.h.auth.account_profile('ou_bulkA')['modules'], [])

    def test_disabled_listing_hides_saved_modules_so_client_must_not_merge_it(self):
        disabled = self.change("B", ["learning", "knowledge"])
        disabled["enabled"] = False
        self.manager.update({"changes": [disabled]}, self.actor)
        self.assertEqual(self.persisted()["users"]["ou_bulkB"]["modules"], ["learning", "knowledge"])
        self.assertEqual(self.item("B")["modules"], [])
        self.assertFalse(self.item("B")["enabled"])

    def test_second_out_of_scope_target_rolls_back_first_change(self):
        self.assert_rejected_atomically([self.change("A", ["change"]), self.change("B", ["change"])],
                                       {"open_id": "ou_bulkAS"})

    def test_preserved_module_outside_actor_authority_rejects_without_stripping(self):
        self.manager.update({"changes": [self.change("AS", ["maintenance", "accounts"])]}, self.actor)
        self.assert_rejected_atomically([self.change("A", ["maintenance", "knowledge", "event", "change"])],
                                       {"open_id": "ou_bulkAS"}, "自己没有的模块")
        self.assertEqual(self.item("A")["modules"], ["maintenance", "knowledge", "event"])

    def test_l4_cannot_receive_accounts_and_empty_revocation_is_explicit(self):
        self.assert_rejected_atomically([self.change("A", ["change"]), self.change("B", ["accounts"])],
                                       message="L4")
        self.assertEqual(self.manager.update({"changes": [self.change("A", [])]}, self.actor), {"changed": 1})
        self.assertEqual(self.item("A")["modules"], [])

    def test_self_peer_higher_and_l2_access_changes_fail_atomically(self):
        actor = {"open_id": "ou_bulkHM"}
        for target in ("HM", "HM2"):
            with self.subTest(target=target):
                self.assert_rejected_atomically([self.change("A", ["change"]), self.change(target, ["accounts"])], actor)
        higher = next(item for item in self.manager.accounts()["items"] if item["open_id"] == LI_SHILONG_OPEN_ID)
        change = {key: higher[key] for key in ("id", "revision", "enabled")}
        self.assert_rejected_atomically([self.change("A", ["change"]), {**change, "modules": ["accounts"]}], actor)
        self.assert_rejected_atomically([self.change("A", ["change"])], {"open_id": "ou_bulkHE"})

    def test_rejected_batch_is_atomic_when_permission_cache_expires(self):
        changes = [self.change("A", ["change"])]
        update = self.manager.update

        def expire_and_update(*args, **kwargs):
            # Expire between the before-snapshot and rejection, without sleeping.
            self.h.auth._permissions_cache_until = 0
            return update(*args, **kwargs)

        with patch.object(self.manager, "update", side_effect=expire_and_update):
            self.assert_rejected_atomically(changes, {"open_id": "ou_bulkHE"})

    def test_blocked_second_identity_and_duplicate_target_fail_atomically(self):
        changes = [self.change("A", ["change"]), self.change("B", ["change"])]
        self.h.login.snapshot["people"]["recB"]["disabled_reason"] = "隔离身份待核对"
        self.assert_rejected_atomically(changes)
        self.h.login.snapshot["people"]["recB"].pop("disabled_reason")
        one = self.change("A", ["change"])
        self.assert_rejected_atomically([one, one], message="重复")

    def test_accepts_300_distinct_accounts_rejects_301_before_saving(self):
        people = self.h.login.snapshot["people"]
        for index in range(300):
            person = copy.deepcopy(people["recA"])
            person.update(id="recLimit" + str(index), name="边界人员" + str(index), login_ids=["ou_bulkLimit" + str(index)])
            people[person["id"]] = person
        self.h.auth._account_index_cache = (None, {})
        listing = self.manager.accounts()["items"]
        changes = [{"id": item["id"], "revision": item["revision"], "enabled": item["enabled"], "modules": ["maintenance"]}
                   for item in listing if item["id"].startswith("recLimit")]
        self.assertEqual(len(changes), 300)
        self.assert_rejected_atomically(changes + [self.change("A", ["change"])], message="300")
        with patch.object(self.h.auth, "_save_permissions_locked", wraps=self.h.auth._save_permissions_locked) as save:
            self.assertEqual(self.manager.update({"changes": changes}, self.actor), {"changed": 300})
            self.assertEqual(save.call_count, 1)
