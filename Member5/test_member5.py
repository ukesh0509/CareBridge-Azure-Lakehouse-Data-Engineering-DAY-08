import unittest, tempfile, shutil, subprocess, sys
from pathlib import Path

class Integration(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.p=Path(tmp.name)
        here=Path(__file__).parent
        shutil.copytree(here/'input',self.p/'input')
        for f in ('run.py','analytics.sql'):
            shutil.copy(here/f,self.p)
    def execute(self):
        return subprocess.run([sys.executable,'run.py'],cwd=self.p,capture_output=True,text=True)
    def corrupt(self,file,old,new):
        p=self.p/'input'/('corrected_'+file)
        self.assertIn(old,p.read_text())
        p.write_text(p.read_text().replace(old,new,1))
        self.assertNotEqual(self.execute().returncode,0)
        self.assertFalse((self.p/'output/dashboard.html').exists())
    def test_count(self): self.corrupt('quality_scorecard.csv','5100','5101')
    def test_money(self): self.corrupt('financial_reconciliation.csv','24575120.54','24575120.55')
    def test_replay(self): self.corrupt('gold_tables.csv','REPLAY_VERIFIED','FAILED')
    def test_gate(self): self.corrupt('gold_gate.json','PASS','BLOCKED')
    def test_repeat(self):
        for i in range(2):
            self.assertEqual(self.execute().returncode,0)
            p=self.p/'output'
            if i==0: first=(p/'dashboard.html').read_bytes()
            self.assertEqual(first,(p/'dashboard.html').read_bytes())
            self.assertEqual(len((p/'audit.jsonl').read_text().splitlines()),9*(i+1))
if __name__=='__main__': unittest.main(verbosity=2)
