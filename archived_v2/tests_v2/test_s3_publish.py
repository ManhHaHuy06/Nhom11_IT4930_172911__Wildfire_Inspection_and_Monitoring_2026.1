import tempfile
import unittest
from pathlib import Path

import pandas as pd

from test_bootstrap import FakeS3
from wildfire_lakehouse_v2.bootstrap.copier import ObjectConflictError
from wildfire_lakehouse_v2.transformations.s3_publish import S3FixturePublisher
from wildfire_lakehouse_v2.transformations.s3_publish import S3PartitionCommitter
from wildfire_lakehouse_v2.jobs.arrow_partition_reader import ArrowStationPartitionReader
from wildfire_lakehouse_v2.jobs.partition_runner import PartitionJobSpec, PartitionOutput, execute_arrow_station_partitions
from wildfire_lakehouse_v2.jobs.fixture_smoke import fixture_relations
from wildfire_lakehouse_v2.jobs.gold_ml import transform_gold_ml_station_partition


class S3FixturePublisherTests(unittest.TestCase):
    def test_dry_run_and_create_only_commit_manifest(self):
        with tempfile.TemporaryDirectory() as td:
            client=FakeS3()
            publisher=S3FixturePublisher(client,Path(td)/"state",bucket="wildfire-test-gold",multipart_threshold=1)
            outputs={"gold_small":pd.DataFrame({"id":[1,2]})}
            args=dict(run_id="r1",input_versions={"silver":"v4"},input_uris={"silver":"s3://wildfire-test-silver/test_fixture/r1/silver.parquet"},job_name="gold",job_version="2",output_version="g1")
            dry=publisher.publish(outputs,**args,dry_run=True)
            self.assertEqual(dry["status"],"dry_run")
            self.assertEqual(client.objects,{})
            self.assertFalse((Path(td)/"state"/"_staging").exists())
            published=publisher.publish(outputs,**args,dry_run=False)
            self.assertEqual(published["status"],"published_verified")
            keys=[key for bucket,key in client.objects if bucket=="wildfire-test-gold"]
            self.assertTrue(any(key.endswith("/manifest.json") for key in keys))
            self.assertTrue(any("/staged/gold_small.parquet" in key for key in keys))
            repeated=publisher.publish(outputs,**args,dry_run=False)
            self.assertEqual(repeated["status"],"already_published_verified")
            with self.assertRaises(ObjectConflictError):
                publisher.publish({"gold_small":pd.DataFrame({"id":[9]})},**args,dry_run=False)

    def test_only_test_buckets_are_allowed(self):
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaisesRegex(ValueError,"wildfire-test"):
                S3FixturePublisher(FakeS3(),td,bucket="wildfire-gold")

    def test_partition_committer_refuses_empty_or_incomplete_manifest(self):
        with tempfile.TemporaryDirectory() as td:
            committer=S3PartitionCommitter(FakeS3(),td,bucket="wildfire-test-gold",run_id="r",output_version="v1",job_name="job",job_version="1",input_versions={"x":"v1"},input_uris={"x":"fixture://x"})
            with self.assertRaisesRegex(ValueError,"quality-gated"):
                committer.commit_manifest({"status":"staged","staged_outputs":[{}]})
            with self.assertRaisesRegex(ValueError,"empty partition run"):
                committer.commit_manifest({"status":"complete","staged_outputs":[]})

    def test_failed_multipart_upload_does_not_publish_complete_manifest(self):
        with tempfile.TemporaryDirectory() as td:
            client=FakeS3(); client.fail_part_number=1
            publisher=S3FixturePublisher(client,Path(td)/"state",bucket="wildfire-test-gold",multipart_threshold=1,retries=1)
            with self.assertRaises(OSError):
                publisher.publish({"gold_small":pd.DataFrame({"id":[1]})},run_id="r2",input_versions={"silver":"v1"},input_uris={"silver":"fixture://silver"},job_name="gold",job_version="1",output_version="g1",dry_run=False)
            self.assertFalse(any(key.endswith("/manifest.json") for _,key in client.objects))
            recovered=publisher.publish({"gold_small":pd.DataFrame({"id":[1]})},run_id="r2",input_versions={"silver":"v1"},input_uris={"silver":"fixture://silver"},job_name="gold",job_version="1",output_version="g1",dry_run=False)
            self.assertEqual(recovered["status"],"published_verified")
            self.assertTrue(any(key.endswith("/manifest.json") for _,key in client.objects))

    def test_arrow_reader_runner_and_partition_committer_publish_manifest_last(self):
        with tempfile.TemporaryDirectory() as td:
            source=Path(td)/"mart.parquet"
            frame=pd.DataFrame({"station_id":["s1","s1"],"date":["2024-01-01","2024-01-02"],"x":[1,2]})
            frame.to_parquet(source,index=False)
            client=FakeS3()
            versions={"mart":"snapshot-v1"}
            uris={"mart":str(source)}
            reader=ArrowStationPartitionReader(uris,versions,frozenset({"mart"}),1,{})
            committer=S3PartitionCommitter(client,Path(td)/"state",bucket="wildfire-test-gold",run_id="run-partition",output_version="gold-v1",job_name="gold_fixture",job_version="1",input_versions=versions,input_uris=uris)
            spec=PartitionJobSpec(job_name="gold_fixture",job_version="1",run_id="run-partition",output_version="gold-v1",dependencies=("mart",),order_by=("station_id","date"),max_partition_rows=10,partition_strategy="station_hash",partition_key=("station_id",),partition_count=1,input_order_by=(("mart",("station_id","date")),))
            result=execute_arrow_station_partitions(spec=spec,selected_partitions=[0],reader=reader,committer=committer,table_name="gold_fixture",transform=lambda inputs,_:PartitionOutput(inputs["mart"]),quality_gates=(lambda output,_: self.assertTrue((output.frame.x>0).all()),),dry_run=False)
            self.assertEqual(result["status"],"published")
            keys=[key for bucket,key in client.objects if bucket=="wildfire-test-gold"]
            self.assertEqual(sum(key.endswith("/manifest.json") for key in keys),1)
            self.assertTrue(any("/staged/gold_fixture/partition=00000.parquet" in key for key in keys))
            repeated=execute_arrow_station_partitions(spec=spec,selected_partitions=[0],reader=reader,committer=committer,table_name="gold_fixture",transform=lambda inputs,_:PartitionOutput(inputs["mart"]),quality_gates=(),dry_run=False)
            self.assertEqual(repeated["publish_result"]["status"],"already_published_verified")

    def test_partition_runner_publishes_gold_ml_features_and_labels_from_fixture(self):
        with tempfile.TemporaryDirectory() as td:
            relations,allowlist=fixture_relations()
            source=Path(td)/"mart.parquet"
            relations["mart_station_daily"].to_parquet(source,index=False)
            client=FakeS3()
            versions={"mart_station_daily":"synthetic-v1"}
            uris={"mart_station_daily":str(source)}
            reader=ArrowStationPartitionReader(uris,versions,frozenset(uris),1,{})
            committer=S3PartitionCommitter(client,Path(td)/"state",bucket="wildfire-test-gold",run_id="gold-ml-run",output_version="gold-ml-v1",job_name="gold_ml_station_day",job_version="1",input_versions=versions,input_uris=uris)
            spec=PartitionJobSpec(job_name="gold_ml_station_day",job_version="1",run_id="gold-ml-run",output_version="gold-ml-v1",dependencies=("mart_station_daily",),order_by=("station_id","date"),max_partition_rows=100,partition_strategy="station_hash",partition_key=("station_id",),partition_count=1,input_order_by=(("mart_station_daily",("station_id","date")),),row_window_preceding=6,row_window_following=7)
            result=execute_arrow_station_partitions(
                spec=spec,selected_partitions=[0],reader=reader,committer=committer,
                table_name="gold_ml_station_day_features",
                transform=lambda inputs,pid:transform_gold_ml_station_partition(inputs,pid,feature_allowlist=allowlist),
                quality_gates=(lambda output,_: self.assertEqual(len(output.frame),7),),dry_run=False,
            )
            self.assertEqual(result["status"],"published")
            self.assertEqual(len(result["manifest"]["staged_outputs"][0]),2)
            keys=[key for bucket,key in client.objects if bucket=="wildfire-test-gold"]
            self.assertTrue(any("gold_ml_station_day_features/partition=00000.parquet" in key for key in keys))
            self.assertTrue(any("gold_ml_label_index/partition=00000.parquet" in key for key in keys))
            self.assertTrue(any(key.endswith("/manifest.json") for key in keys))


if __name__=="__main__": unittest.main()
