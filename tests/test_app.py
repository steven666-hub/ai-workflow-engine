import os,tempfile,unittest
from fastapi.testclient import TestClient
import app
class WorkflowTest(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();app.DB=os.path.join(self.tmp.name,"test.db");self.c=TestClient(app.app);self.h={"X-Workflow-Key":app.KEY}
    def tearDown(self):self.tmp.cleanup()
    def call(self,path,body):return self.c.post(path,headers=self.h,json=body)
    def test_approval(self):
        w=self.call("/workflows",{"name":"test","nodes":[{"id":"a","type":"input"},{"id":"b","type":"approval","depends_on":["a"]},{"id":"c","type":"output","depends_on":["b"]}]}).json()["id"]
        r=self.call(f"/webhooks/{w}",{"data":{"hello":"world"}}).json()["id"]
        self.assertEqual(self.call("/worker/tick",{}).json()["status"],"waiting")
        self.assertEqual(self.call(f"/runs/{r}/approval",{"approved":True}).json()["status"],"queued")
        d=self.call("/worker/tick",{}).json();self.assertEqual(d["status"],"completed");self.assertTrue(d["outputs"]["b"])
        self.assertGreater(len(d["logs"]),3)
    def test_cycle_invalid_key_and_retry(self):
        self.assertEqual(self.call("/workflows",{"name":"cycle","nodes":[{"id":"a","type":"input","depends_on":["a"]}]}).status_code,422)
        self.assertEqual(self.c.get("/workflows").status_code,401)
        w=self.call("/workflows",{"name":"error","nodes":[{"id":"a","type":"tool","config":{"name":"bad"}}]}).json()["id"]
        self.call(f"/workflows/{w}/runs",{})
        r=self.call("/worker/tick",{}).json()
        self.assertEqual(r["status"],"failed");self.assertEqual(sum(x["event"]=="retry" for x in r["logs"]),2)
if __name__=="__main__":unittest.main()
