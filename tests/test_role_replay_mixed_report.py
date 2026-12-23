import gzip
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from replay_mixed_report import compare, digest, signature, summarize, validate_answer, verify_timing


def fixture(strategy, new):
    history = 3000-new
    cuts = [history+1000] if strategy=="batch" else [history,history+512,history+1000]
    driver = dict(cuts=cuts)
    if strategy=="lambda":
        driver["speed"] = dict(start_s=1, cuts=[dict(end=end,committed_s=t)
                                                  for end,t in zip(cuts[1:],(105,205))])
    rows = [dict(end=end,id=str(i),project_start_s=end-history+10,read_s=end-history+15,
                 new_live_keys=min(new,end-history),verified=True,reused=bool(i and not new))
            for i,end in enumerate(cuts)]
    sent = [i/5 for i in range(1000)]
    timing = summarize(history,1000,0,sent,rows,5,new)
    timing.update(sent_s=sent,sends_during_history_input=26)
    return dict(strategy=strategy,driver=driver,publications=rows,timing=timing,
                history_consumed_s=5,start_s=0)


def answer(swapped=False):
    return dict(articles=[[key] for key in "abcd"],events=[["a",2],["b",2]],reviews=[],
                links=[[k,a,"link"] for k,a in zip("abcd","abba" if swapped else "abab")])


def proof(data):
    return dict(answer_sha256=signature(data),counts={k:len(v) for k,v in data.items()})


class MixedReportTests(unittest.TestCase):
    def test_assignment(self):
        data = answer()
        validate_answer(data,proof(data))
        data["links"][2][0] = "d"
        with self.assertRaises(ValueError):
            validate_answer(data,proof(data))

    def test_clock(self):
        trial = fixture("lambda",1000)
        verify_timing(trial,3000,1000)
        trial["timing"]["drain_s"] += 1
        with self.assertRaises(ValueError):
            verify_timing(trial,3000,1000)

    def test_matching_counts_can_hide_different_assignments(self):
        with TemporaryDirectory() as tmp:
            exp = Path(tmp)
            plan = exp/"q_plan.json"
            plan.write_text("{}")
            state = dict(steps={},phase="gate_queue_complete_remaining_plan_pending",plan_sha256=digest(plan))
            ref = dict(core_sha256="frozen",profiles={})
            audit = dict(profiles={"holdout":{"new_keys":1000},"overlap":{"new_keys":0}})
            for profile,new in (("holdout",1000),("overlap",0)):
                facts = dict(counts=dict(messages=4000-new),statuses={},revision=3000,facts_sha256="rows")
                ref["profiles"][profile] = facts
                for strategy in ("batch","kappa","lambda"):
                    name = "mixed_"+strategy+"_"+profile
                    folder = exp/"replay_checks"/name
                    folder.mkdir(parents=True)
                    path = folder/"mixed_validation.json"
                    inputs = folder/"input_audit.json"
                    inputs.write_text(json.dumps(audit))
                    record = fixture(strategy,new)
                    record.update(profile=profile,trial_id=name,status="passed",core_sha256="frozen",
                                  radius_hours=48,business_source_unchanged=True,production_pointer_unchanged=True,
                                  audit_sha256=digest(inputs),facts=facts,memory_peak_bytes=100,container_cpu_s=1)
                    for row in record["publications"]:
                        row.update(proof(answer()),keys_sha256="keys")
                    with gzip.open(folder/(signature(answer())+".json.gz"),"wt") as f:
                        json.dump(answer(),f)
                    path.write_text(json.dumps(record))
                    state["steps"][name] = dict(status="passed",evidence=dict(path=str(path),sha256=digest(path)))
            with patch("replay_mixed_report.load_trial",return_value=(ref,audit,"ref")):
                (exp/"q.json").write_text(json.dumps(state))
                self.assertEqual(len(compare(exp,"q")["trials"]),6)
                replacement = answer(True)
                record["publications"][-1].update(proof(replacement))
                with gzip.open(folder/(signature(replacement)+".json.gz"),"wt") as f:
                    json.dump(replacement,f)
                path.write_text(json.dumps(record))
                state["steps"][name]["evidence"]["sha256"] = digest(path)
                (exp/"q.json").write_text(json.dumps(state))
                with self.assertRaisesRegex(ValueError,"identity mismatch"):
                    compare(exp,"q")
