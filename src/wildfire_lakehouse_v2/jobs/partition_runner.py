"""Bounded, deterministic partition runner with a manifest commit boundary."""
from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field
from typing import Callable, Iterable, Mapping

logger = logging.getLogger("wildfire_v2.partition_runner")


@dataclass(frozen=True)
class PartitionJobSpec:
    job_name: str
    job_version: str
    run_id: str
    output_version: str
    dependencies: tuple[str, ...]
    order_by: tuple[str, ...]
    max_partition_rows: int
    partition_strategy: str
    partition_key: tuple[str, ...]
    partition_count: int
    input_order_by: tuple[tuple[str, tuple[str, ...]], ...] = ()
    row_window_preceding: int = 0
    row_window_following: int = 0

    def validate(self):
        for value,name in ((self.job_name,"job_name"),(self.job_version,"job_version"),(self.run_id,"run_id"),(self.output_version,"output_version")):
            if not value or "/" in value or "\\" in value or ".." in value: raise ValueError(f"unsafe or empty {name}")
        if self.max_partition_rows<1 or self.partition_count<1: raise ValueError("positive bounded partition settings are required")
        if (self.row_window_preceding or self.row_window_following) and (self.partition_strategy!="station_hash" or self.partition_key!=("station_id",)):
            raise ValueError("ROWS-window jobs require station_hash partitioning on station_id; date partitions split window context")
        if self.partition_strategy not in {"station_hash","date","custom"}: raise ValueError("unsupported partition strategy")
        order_map=dict(self.input_order_by)
        if set(self.dependencies)-set(order_map): raise ValueError("input_order_by must define deterministic keys for every dependency")
        if any(not cols for cols in order_map.values()): raise ValueError("each input dependency needs at least one ordering column")


@dataclass(frozen=True)
class PartitionOutput:
    frame: object
    key_complete: bool = True
    artifacts: Mapping[str, object] = field(default_factory=dict)


@dataclass(frozen=True)
class PartitionInput:
    frames: Mapping[str, object]
    # Reader attests it selected complete key histories, not just same-date shards.
    key_complete: bool = False
    bounded_read: bool = False


def _stable_partition(value: object, count: int) -> int:
    digest=hashlib.sha256(str(value).encode("utf-8")).digest()
    return int.from_bytes(digest[:8],"big")%count


def run_partitions(*, spec: PartitionJobSpec, selected_partitions: Iterable[int], input_versions: Mapping[str,str], input_uris: Mapping[str,str], read_partition: Callable[[int,int],PartitionInput], transform: Callable[[Mapping[str,object],int],PartitionOutput], quality_gates: tuple[Callable[[PartitionOutput,int],None],...], stage: Callable[[PartitionOutput,int],Mapping[str,object]]|None, publish: Callable[[Mapping[str,object]],object]|None, abort: Callable[[tuple[Mapping[str,object],...],Exception],None]|None, dry_run: bool=True):
    """Run one selected set of bounded partitions; publish is invoked only after all gates pass.

    Reader receives the row bound and must enforce it before materializing a
    partition, as well as prune to the selected hash/date partition. ROWS-window
    readers attest complete station histories. Output callbacks stage privately
    and publish a single final manifest/commit marker.
    """
    spec.validate()
    if not input_versions or set(input_versions)!=set(input_uris): raise ValueError("explicit input URI and version required for every dependency")
    missing=set(spec.dependencies)-set(input_versions)
    if missing: raise ValueError(f"dependency versions missing: {sorted(missing)}")
    if not dry_run and (stage is None or publish is None): raise ValueError("non-dry-run execution requires staging and atomic commit callbacks")
    chosen=tuple(sorted(set(selected_partitions)))
    if not chosen: raise ValueError("at least one partition must be selected")
    if any(p<0 or p>=spec.partition_count for p in chosen): raise ValueError("selected partition index is outside partition_count")
    staged=[]; counts=[]
    try:
        for partition_id in chosen:
            partition_input=read_partition(partition_id,spec.max_partition_rows)
            if not isinstance(partition_input,PartitionInput) or not partition_input.bounded_read:
                raise ValueError("partition reader must attest bounded_read after enforcing max_rows before materialization")
            inputs=partition_input.frames
            key_complete=partition_input.key_complete
            if set(spec.dependencies)-set(inputs): raise ValueError(f"partition {partition_id} missing dependency frames")
            inputs={name:inputs[name] for name in spec.dependencies}
            for name,frame in inputs.items():
                ordering=dict(spec.input_order_by)[name]
                required=set(ordering)
                if not required.issubset(frame.columns): raise ValueError(f"{name} missing deterministic ordering columns: {sorted(required-set(frame.columns))}")
                if len(frame)>spec.max_partition_rows: raise MemoryError(f"partition {partition_id}/{name} has {len(frame)} rows, exceeds bound {spec.max_partition_rows}")
                if spec.partition_strategy=="station_hash":
                    if "station_id" not in frame: raise ValueError(f"{name} missing station_id for station-hash partition")
                    wrong=[v for v in frame.station_id.dropna().unique() if _stable_partition(v,spec.partition_count)!=partition_id]
                    if wrong: raise ValueError(f"partition {partition_id} contains stations assigned to other partitions")
            ordered={name:frame.sort_values(list(dict(spec.input_order_by)[name]),kind="mergesort").reset_index(drop=True) for name,frame in inputs.items()}
            result=transform(ordered,partition_id)
            if not isinstance(result,PartitionOutput): raise TypeError("transform must return PartitionOutput")
            if not set(spec.order_by).issubset(result.frame.columns):
                raise ValueError(f"transformed output missing deterministic ordering columns: {sorted(set(spec.order_by)-set(result.frame.columns))}")
            raw_result = result
            ordered_artifacts = {}
            # Multi-table jobs sort every artifact by the same declared business order.
            raw_artifacts = raw_result.artifacts or {}
            for artifact_name, artifact_frame in sorted(raw_artifacts.items()):
                if not artifact_name or "/" in artifact_name or "\\" in artifact_name:
                    raise ValueError("artifact names must be safe path segments")
                if not set(spec.order_by).issubset(artifact_frame.columns):
                    raise ValueError(f"artifact {artifact_name} missing deterministic ordering columns")
                ordered_artifacts[artifact_name] = artifact_frame.sort_values(list(spec.order_by), kind="mergesort").reset_index(drop=True)
            result=PartitionOutput(raw_result.frame.sort_values(list(spec.order_by),kind="mergesort").reset_index(drop=True),raw_result.key_complete,ordered_artifacts)
            if (spec.row_window_preceding or spec.row_window_following) and (not result.key_complete or not key_complete):
                raise ValueError("ROWS windows require complete station history/future context in each partition")
            if len(result.frame)>spec.max_partition_rows: raise MemoryError("transformed partition exceeds configured row bound")
            for gate in quality_gates: gate(result,partition_id)
            counts.append({"partition_id":partition_id,"rows":len(result.frame)})
            if not dry_run:
                staged.append(stage(result,partition_id))
        manifest={"status":"complete","run_id":spec.run_id,"job_name":spec.job_name,"job_version":spec.job_version,"output_version":spec.output_version,"input_versions":dict(sorted(input_versions.items())),"input_uris":dict(sorted(input_uris.items())),"partition_strategy":spec.partition_strategy,"partition_key":list(spec.partition_key),"partition_count":spec.partition_count,"selected_partitions":list(chosen),"row_window":{"preceding_rows":spec.row_window_preceding,"following_rows":spec.row_window_following,"complete_station_history_required":bool(spec.row_window_preceding or spec.row_window_following)},"partitions":counts,"staged_outputs":staged}
        if dry_run: return {"status":"dry_run","manifest":manifest}
        published=publish(manifest)
        return {"status":"published","manifest":manifest,"publish_result":published}
    except Exception as exc:
        if not dry_run and abort is not None:
            abort(tuple(staged),exc)
        raise


def execute_arrow_station_partitions(*, spec: PartitionJobSpec, selected_partitions: Iterable[int],
                                     reader, committer, table_name: str,
                                     transform: Callable[[Mapping[str, object], int], PartitionOutput],
                                     quality_gates: tuple[Callable[[PartitionOutput, int], None], ...],
                                     dry_run: bool = True):
    """Connect complete-snapshot Arrow reader, gates, and test-only S3 committer.

    This adapter intentionally supports station-hash partitions only. It does
    not partition unmatched HMS/global aggregates; those require a separate
    global job and must not be dropped into a station partition.
    """
    if spec.partition_strategy != "station_hash" or spec.partition_key != ("station_id",):
        raise ValueError("ArrowStationPartitionReader requires station_hash partitioning by station_id")
    if reader.partition_count != spec.partition_count:
        raise ValueError("reader and job partition_count differ")
    if dict(reader.input_versions) != dict(committer.input_versions):
        raise ValueError("reader snapshot versions differ from publication lineage")
    if dict(reader.input_uris) != dict(committer.input_uris):
        raise ValueError("reader snapshot URIs differ from publication lineage")

    def stage(result: PartitionOutput, partition_id: int):
        tables = {table_name: result.frame, **dict(result.artifacts)}
        return [committer.stage_partition(frame, partition_id, table_name=name)
                for name, frame in sorted(tables.items())]

    def abort(staged: tuple[Mapping[str, object], ...], exc: Exception):
        # Immutable staged objects are uncommitted without the final manifest.
        # Keep them for forensic review and idempotent resume; no delete action.
        logger.error("partition_run_aborted_without_manifest", extra={
            "run_id": spec.run_id, "job_name": spec.job_name,
            "staged_partition_count": len(staged), "failure_type": type(exc).__name__,
        })

    return run_partitions(
        spec=spec,
        selected_partitions=selected_partitions,
        input_versions=reader.input_versions,
        input_uris=reader.input_uris,
        read_partition=reader.read,
        transform=transform,
        quality_gates=quality_gates,
        stage=stage if not dry_run else None,
        publish=committer.commit_manifest if not dry_run else None,
        abort=abort,
        dry_run=dry_run,
    )

