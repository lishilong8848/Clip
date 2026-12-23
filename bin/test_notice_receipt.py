import shutil
import subprocess
import threading
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch

from lan_bitable_template_portal.state_store import LanPortalStateStore

from lan_bitable_template_portal.portal_service import MaintenancePortalService
from lan_bitable_template_portal.workbench_lite import render_workbench_lite


class NoticeReceiptTests(unittest.TestCase):
    def test_receipt_route_does_not_replace_either_submit_route(self):
        from fastapi.testclient import TestClient
        from clipflow_backend.main import FastAPIPortalController
        from lan_bitable_template_portal.server import PortalRuntime

        controller = FastAPIPortalController(host="127.0.0.1", port=18766)
        app = controller._build_app()
        paths = {r.path: r.endpoint for r in app.routes if "POST" in (r.methods or ())}
        self.assertIs(paths["/api/maintenance-actions"], paths["/api/workbench-actions"])
        client = TestClient(app)
        self.addCleanup(client.close)
        session = {"user": {"open_id": "alice"}}
        with patch.object(controller, "_current_session", return_value=session), \
                patch("lan_bitable_template_portal.module_access.allowed_modules", return_value={"maintenance"}), \
                patch.object(controller, "_job_visible_to_session", return_value=True) as visible, \
                patch.object(PortalRuntime.service, "notice_job_for_operation",
                             return_value={"job_id": "j", "request": {"private": True}}):
            url = "/api/workbench-actions/receipt?operation_id=op&work_type=maintenance"
            self.assertEqual(client.get(url).json(), {"ok": True, "data": {"job_id": "j"}})
            visible.return_value = False
            self.assertEqual(client.get(url).json()["data"]["job_id"], "")

    def test_receipt_is_scoped_to_submitter(self):
        service = MaintenancePortalService.__new__(MaintenancePortalService)
        service._jobs_lock = threading.RLock()
        request = {"action": "start", "_auth_open_id": "alice", "work_type": "maintenance"}
        job = {"operation_id": "op", "job_id": "j", "request": request}
        service._jobs = {"j": job}
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        service._state_store = LanPortalStateStore(Path(tmp.name) / "test.sqlite")
        session = {"user": {"open_id": "alice"}}
        lookup = service.notice_job_for_operation
        self.assertEqual(lookup("op", session)["job_id"], "j")
        self.assertIsNone(lookup("op", {"user": {"open_id": "bob"}}))
        self.assertIsNone(lookup("other", session))
        self.assertIsNone(lookup("op", {}))
        request["_admin_impersonation_id"] = "different"
        self.assertIsNone(lookup("op", session))
        del request["_admin_impersonation_id"]
        service._state_store.put_document("notice_action_job", "j", job)
        service._jobs.clear()
        self.assertEqual(lookup("op", session)["job_id"], "j")
        self.assertIsNone(lookup("op", {"user": {"open_id": "bob"}}))

    @unittest.skipUnless(shutil.which("node"), "requires Node")
    def test_interrupted_submission(self):
        html = render_workbench_lite(
            payload={"records": [], "ongoing": [], "daily_summary": {"stats": {}}},
            session={"name": "测试用户", "is_admin": False},
            scope="B", work_type="maintenance",
        )
        js = html[html.index("const uncertainNotices"):html.index("async function pollSubmittedJob")]
        subprocess.run(["node", "-"], input=js + r"""
const assert = require('node:assert/strict');
const sleep = async () => {}, setLiteStatus = () => {};
const form = {isConnected:true,dataset:{}};
const payload = id => ({scope:"B",action:"start",work_type:"maintenance",
  record_id:"plan",operation_id:id,patch:{operation_id:id}});
const reply = (data,status=200)=>({ok:status<400,status,json:async()=>data});
async function test(){
  let posts=[], reads=0, mode="lost";
  global.fetch=async(url,opts)=>{
    if(opts.method==="POST"){
      posts.push(opts.body);
      if(mode==="deny") return reply({ok:false,error_code:"confirmation_required"},409);
      if(mode==="empty") return reply({});
      if(mode==="retry" && posts.length===2) return reply({ok:true,job_id:'j'});
      throw new TypeError("Failed to fetch");
    }
    assert.match(url,/receipt\?operation_id=op&work_type=maintenance/);
    reads++;
    if(mode==="offline") throw new TypeError("Failed to fetch");
    return reply({ok:true,data:{job_id:mode==="retry"?"":"j"}});
  };
  const send=(id='op')=>submitLiteNotice(payload(id),form);
  for(mode of ["lost","empty","retry"]){
    posts=[];reads=0;
    assert.equal((await send()).data.job_id,"j");
    assert.equal(posts.length,mode==="retry"?2:1);
    assert.equal(new Set(posts).size,1);
    assert.ok(reads);
  }
  posts=[]; mode="offline";
  await assert.rejects(send(),/待核对/);
  await assert.rejects(send('new'),/待核对/);
  mode="lost";
  const edited=payload('edited');
  edited.patch.title='new';
  await assert.rejects(submitLiteNotice(edited, form),/本次修改未发送/);
  assert.equal((await send('new')).data.job_id,"j");
  assert.equal(form.dataset.submitOperationId,"op");
  assert.equal(posts.length,1);
  mode="deny"; reads=0;
  assert.equal((await send()).data.error_code,"confirmation_required");
  assert.equal(reads,0);
}
test().catch(e=>{console.error(e);process.exitCode=1});
""", encoding="utf8", check=True, timeout=15)
