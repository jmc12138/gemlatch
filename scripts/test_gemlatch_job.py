import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import gemlatch_job as j

class PlanTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.root=Path(self.tmp.name).resolve()
    def tearDown(self): self.tmp.cleanup()
    def plan(self,paths=None,deps=None):
        return {"summary":"test","tasks":[{"id":"a","prompt":"write a","write_paths":paths or ["a.txt"],"depends_on":deps or []}],"review":"read output"}
    def test_valid_plan(self):
        self.assertEqual(j.validate_plan(self.plan(),self.root)["tasks"][0]["write_paths"],["a.txt"])
    def test_reject_escape(self):
        for bad in ["../x","C:/x","/x","a\\x",".git/config",".runtime/key","secret.key","**/x","a/../x"]:
            with self.subTest(bad=bad),self.assertRaises(ValueError):
                j.validate_plan(self.plan([bad]),self.root)
    def test_reject_cycle(self):
        with self.assertRaises(ValueError):j.validate_plan(self.plan(deps=["a"]),self.root)
    def test_reject_unknown_fields(self):
        p=self.plan();p["tasks"][0]["shell_exec"]="danger"
        with self.assertRaises(ValueError):j.validate_plan(p,self.root)
    def test_workspace_policy_is_operator_controlled(self):
        outside=self.root.parent/"not-authorized"
        with patch.dict(j.os.environ,{"GEMLATCH_JOB_ALLOWED_ROOTS":str(self.root)}):
            self.assertTrue(j.allowed_workspace(self.root))
            self.assertTrue(j.allowed_workspace(self.root/"child"))
            self.assertFalse(j.allowed_workspace(outside))
    def test_arbitrary_acceptance_commands_rejected(self):
        p=self.plan();p["tasks"][0]["acceptance_presets"]=["preset:cargo_check && other"]
        with self.assertRaises(ValueError):j.validate_plan(p,self.root)
        p["tasks"][0]["acceptance_presets"]=["preset:cargo_check"]
        self.assertEqual(j.validate_plan(p,self.root)["tasks"][0]["acceptance_presets"],["preset:cargo_check"])
    def test_read_only_has_no_write_scope(self):
        t=j.batch_item({"id":"x","prompt":"inspect","write_paths":[]})
        self.assertEqual(t["access"],"read_only")
        self.assertNotIn("allow_write",t)
    def test_exact_write_scope(self):
        t=j.batch_item({"id":"x","prompt":"write","write_paths":["a.txt"]},True)
        self.assertEqual(t["allow_write"],["a.txt"])
        self.assertTrue(t["isolate"])
    def test_parse_fenced_json(self):
        self.assertEqual(j.parse_json("\x60\x60\x60json\n{\"a\":1}\n\x60\x60\x60"),{"a":1})

class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.base=Path(self.tmp.name).resolve()
        self.root=self.base/"project";self.root.mkdir()
        self.home=self.base/"jobs";self.home.mkdir()
        self.jid="j_"+"a"*20
        self.d=self.home/self.jid
        j.save(self.d/"request.json",{"prompt":"write total.txt","workspace":str(self.root),"max_parallel":4,"mode":"gemini_lead"})
        j.save(self.d/"state.json",{"job_id":self.jid,"status":"queued","mode":"gemini_lead","stages":{}})
        self.r=j.Runner(self.home,self.jid,3006)
    def tearDown(self): self.tmp.cleanup()
    def report(self,id,summary):
        return {"id":id,"task_id":"task_"+id,"summary":json.dumps(summary) if isinstance(summary,dict) else summary,"changed_files":[],"report_path":str(self.d/(id+".json"))}
    def test_review_then_repair(self):
        seen=[]
        def stage(name,tasks,parallel=1):
            seen.append(name)
            if name=="planning":
                return [self.report("lead",{"tasks":[{"id":"write","prompt":"write", "write_paths":["total.txt"]}],"summary":"plan","review":"check total"})]
            if name=="work0":
                (self.root/"total.txt").write_text("wrong")
                return [self.report("writer","wrote total")]
            if name=="review0":
                return [self.report("review0",{"verdict":"revise","summary":"incorrect","repair_prompt":"use 25","write_paths":["total.txt"]})]
            if name=="repair0":
                (self.root/"total.txt").write_text("25")
                return [self.report("repair","fixed")]
            if name=="review1":
                self.assertEqual((self.root/"total.txt").read_text(),"25")
                return [self.report("review1",{"verdict":"pass","summary":"sum 25 verified"})]
            self.fail(name)
        with patch.object(self.r,"stage",side_effect=stage):
            self.r.run()
        s=j.load(self.d/"state.json")
        self.assertEqual(s["status"],"completed")
        self.assertEqual(seen,["planning","work0","review0","repair0","review1"])
        self.assertEqual(s["artifacts"][0]["sha256"],j.digest(b"25"))
    def test_missing_artifact_never_passes(self):
        def stage(name,tasks,parallel=1):
            if name=="planning":return [self.report("lead",{"tasks":[{"id":"write","prompt":"write","write_paths":["total.txt"]}]})]
            if name=="work0":return [self.report("writer","claimed completion")]
            return [self.report("reviewer",{"verdict":"pass","summary":"declared pass"})]
        with patch.object(self.r,"stage",side_effect=stage),self.assertRaises(j.Pause):
            self.r.run()
    def test_repair_scope_cannot_expand(self):
        def stage(name,tasks,parallel=1):
            if name=="planning":return [self.report("lead",{"tasks":[{"id":"write","prompt":"write","write_paths":["total.txt"]}]})]
            if name=="work0":return [self.report("writer","claimed completion")]
            return [self.report("reviewer",{"verdict":"revise","summary":"bad","repair_prompt":"change secret","write_paths":["secret.txt"]})]
        with patch.object(self.r,"stage",side_effect=stage),self.assertRaises(j.Pause):
            self.r.run()
    def test_workspace_switch_and_restore_only_when_idle(self):
        other=self.base/"other";other.mkdir()
        self.r.req["allow_workspace_switch"]=True
        with patch.object(j,"allowed_workspace",return_value=True),patch.object(self.r.gw,"health",side_effect=[
                {"root":str(other),"active_task_ids":[],"in_flight_calls":0},
                {"root":str(self.root),"active_task_ids":[],"in_flight_calls":0},
                {"root":str(self.root),"active_task_ids":[],"in_flight_calls":0}
            ]),patch.object(self.r.gw,"active_batches",return_value=[]),patch.object(self.r.gw,"switch") as switch:
            self.r.wait_idle()
            self.r.restore_workspace()
            self.assertEqual([c.args[0] for c in switch.call_args_list],[self.root,other])
        self.assertEqual(self.r.s["workspace_restore"],"restored")
    def test_recover_only_nonterminal_jobs(self):
        jobs=j.Jobs(self.home,3006)
        done="j_"+"b"*20
        j.save(self.home/done/"state.json",{"job_id":done,"status":"paused"})
        with patch.object(jobs,"spawn") as spawn:
            self.assertEqual(jobs.recover()["recovered_jobs"],[self.jid])
            spawn.assert_called_once_with(self.jid)
    def test_cancel_before_dispatch(self):
        (self.d/"cancel").touch()
        with self.assertRaises(j.Stop):self.r.run()
    def test_job_id_rejects_traversal(self):
        with self.assertRaises(ValueError):j.Jobs(self.home,3006).path("../../foo")
    def test_exact_idempotence_and_detach(self):
        jobs=j.Jobs(self.home,3006)
        with patch.object(j.Gateway,"health",return_value={"root":str(self.root),"active_task_ids":[]}),patch.object(jobs,"spawn") as launch:
            a=jobs.submit("a",str(self.root),"idem")
            b=jobs.submit("a",str(self.root),"idem")
            self.assertEqual(a["job_id"],b["job_id"]);self.assertEqual(launch.call_count,2)
            with self.assertRaises(ValueError):jobs.submit("b",str(self.root),"idem")

if __name__=="__main__":unittest.main()
