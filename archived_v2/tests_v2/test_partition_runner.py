import unittest
import tempfile
from pathlib import Path

import pandas as pd

from wildfire_lakehouse_v2.jobs.partition_runner import PartitionInput, PartitionJobSpec, PartitionOutput, _stable_partition, run_partitions
from wildfire_lakehouse_v2.jobs.arrow_partition_reader import ArrowStationPartitionReader


class PartitionRunnerTests(unittest.TestCase):
    def spec(self, **kwargs):
        base=dict(job_name="fixture",job_version="1",run_id="run1",output_version="v1",dependencies=("mart",),order_by=("station_id","date"),max_partition_rows=100,partition_strategy="station_hash",partition_key=("station_id",),partition_count=1,input_order_by=(("mart",("station_id","date")),),row_window_preceding=6,row_window_following=7)
        base.update(kwargs)
        return PartitionJobSpec(**base)

    def test_window_job_rejects_date_partitioning_without_halo_strategy(self):
        with self.assertRaisesRegex(ValueError,"ROWS-window"):
            self.spec(partition_strategy="date",partition_key=("date",)).validate()

    def test_manifest_publish_occurs_after_all_quality_gates(self):
        frame=pd.DataFrame({"station_id":["s1"],"date":["2024-01-01"],"x":[1]})
        calls=[]
        def read(_,max_rows): return PartitionInput({"mart":frame},key_complete=True,bounded_read=len(frame)<=max_rows)
        def transform(inputs,_): return PartitionOutput(inputs["mart"],key_complete=True)
        def gate(result,_): self.assertEqual(len(result.frame),1)
        def stage(result,pid): calls.append(("stage",pid)); return {"uri":f"stage/{pid}"}
        def publish(manifest): calls.append(("publish",manifest["status"])); return "commit-manifest"
        result=run_partitions(spec=self.spec(),selected_partitions=[0],input_versions={"mart":"v1"},input_uris={"mart":"fixture://mart"},read_partition=read,transform=transform,quality_gates=(gate,),stage=stage,publish=publish,abort=None,dry_run=False)
        self.assertEqual(result["status"],"published")
        self.assertEqual(calls,[("stage",0),("publish","complete")])

    def test_window_job_requires_complete_key_context_from_reader(self):
        frame=pd.DataFrame({"station_id":["s1"],"date":["2024-01-01"],"x":[1]})
        with self.assertRaisesRegex(ValueError,"complete station history"):
            run_partitions(spec=self.spec(),selected_partitions=[0],input_versions={"mart":"v1"},input_uris={"mart":"fixture://mart"},read_partition=lambda _,max_rows:PartitionInput({"mart":frame},key_complete=False,bounded_read=True),transform=lambda inputs,_:PartitionOutput(inputs["mart"]),quality_gates=(),stage=None,publish=None,abort=None,dry_run=True)

    def test_missing_dependency_version_and_memory_bound_fail_closed(self):
        frame=pd.DataFrame({"station_id":["s1"],"date":["2024-01-01"]})
        args=dict(spec=self.spec(),selected_partitions=[0],input_versions={},input_uris={},read_partition=lambda _,max_rows:PartitionInput({"mart":frame},True,True),transform=lambda x,_:PartitionOutput(x["mart"],True),quality_gates=(),stage=None,publish=None,abort=None,dry_run=True)
        with self.assertRaisesRegex(ValueError,"input URI and version"):
            run_partitions(**args)
        args["input_versions"]={"mart":"v1"}; args["input_uris"]={"mart":"fixture://mart"}; args["spec"]=self.spec(max_partition_rows=0)
        with self.assertRaises(ValueError): run_partitions(**args)

    def test_quality_failure_aborts_staging_without_publish(self):
        spec=self.spec(partition_count=2)
        station_by_partition={}
        candidate=0
        while len(station_by_partition)<2:
            station=f"s{candidate}"; station_by_partition.setdefault(_stable_partition(station,2),station); candidate+=1
        calls=[]
        def read(pid,max_rows):
            frame=pd.DataFrame({"station_id":[station_by_partition[pid]],"date":["2024-01-01"]})
            return PartitionInput({"mart":frame},key_complete=True,bounded_read=len(frame)<=max_rows)
        def fail_second(_,pid):
            if pid==1: raise ValueError("fixture quality failure")
        with self.assertRaisesRegex(ValueError,"fixture quality failure"):
            run_partitions(spec=spec,selected_partitions=[0,1],input_versions={"mart":"v1"},input_uris={"mart":"fixture://mart"},read_partition=read,transform=lambda x,_:PartitionOutput(x["mart"],True),quality_gates=(fail_second,),stage=lambda _,pid:(calls.append(("stage",pid)) or {"uri":f"staged/{pid}"}),publish=lambda _:(calls.append("publish")),abort=lambda staged,exc:calls.append(("abort",len(staged))),dry_run=False)
        self.assertEqual(calls,[("stage",0),("abort",1)])

    def test_arrow_reader_selects_complete_station_hash_partition_with_bound(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "mart.parquet"
            pd.DataFrame({"station_id":["s1","s1","s2"],"date":[1,2,1],"x":[10,11,20]}).to_parquet(path,index=False)
            reader = ArrowStationPartitionReader(
                input_uris={"mart":str(path)}, input_versions={"mart":"snapshot-1"},
                complete_snapshot_dependencies=frozenset({"mart"}), partition_count=2, s3_options={}, batch_size=1,
            )
            partition = _stable_partition("s1",2)
            result = reader.read(partition,2)
            self.assertTrue(result.bounded_read)
            self.assertTrue(result.key_complete)
            self.assertEqual(set(result.frames["mart"].station_id),{"s1"})
            with self.assertRaisesRegex(MemoryError,"row bound"):
                reader.read(partition,1)

    def test_arrow_reader_rejects_null_station_semantics_and_incomplete_snapshot(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "mart.parquet"
            pd.DataFrame({"station_id":["s1",None],"date":[1,2]}).to_parquet(path,index=False)
            reader = ArrowStationPartitionReader({"mart":str(path)},{"mart":"snapshot-1"},frozenset({"mart"}),1,{})
            with self.assertRaisesRegex(ValueError,"null station_id"):
                reader.read(0,10)
            with self.assertRaisesRegex(ValueError,"complete immutable snapshot"):
                ArrowStationPartitionReader({"mart":str(path)},{"mart":"snapshot-1"},frozenset(),1,{})


if __name__=="__main__": unittest.main()
