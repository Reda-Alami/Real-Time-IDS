import tempfile,unittest,json
from pathlib import Path
from live import payload

class TestLive(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        p=dict(published_at='2026-12-25T10:00:11Z',source_ip='192.0.2.1',model_name='decision_tree',model_version='1',latency_ms=12)
        self.rows=[dict(p,event_id=str(i),predicted_class='ATTACK' if i<2 else 'BENIGN') for i in range(10)]
        (self.root/'predictions-0.jsonl').write_text('\n'.join(map(json.dumps,self.rows)))
    def test_alerts(self):
        self.assertEqual(payload(self.root)['rows'][0][2:],[10,2])
        (self.root/'alerts-0.jsonl').write_text('\n'.join(json.dumps(dict(r,alert_id=str(i))) for i,r in enumerate(self.rows[:2])))
        self.assertEqual(payload(self.root)['archive'],dict(total=2,unique=2))
    def test_metrics(self):
        f=self.root/'metrics.json'
        for run,expected in [('other',0),(self.root.name,1)]:
            f.write_text(json.dumps(dict(schema_version=1,run_id=run,backlog=10)))
            self.assertEqual(len(payload(self.root)['bench']['micro_batches']),expected)
    def test_second_window(self):
        (self.root/'predictions-1.jsonl').write_text(json.dumps(dict(self.rows[0],event_id='new',published_at='2026-12-25T10:00:21Z',latency_ms=40)))
        d=payload(self.root)
        self.assertEqual(len(d['rows']),2)
        self.assertEqual(d['stats']['ms'],[12,40,40])
    def test_duplicate(self):
        (self.root/'predictions-1.jsonl').write_text(json.dumps(self.rows[0]))
        with self.assertRaises(ValueError): payload(self.root)

if __name__=='__main__': unittest.main()
