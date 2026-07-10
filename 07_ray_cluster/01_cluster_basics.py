"""
Ray Cluster: Cluster Management
================================
Manage Ray clusters using the Ray cluster launcher and Python APIs.
"""

import ray
import os

ray.init(ignore_reinit_error=True)


# 1. View cluster resources
cluster_resources = ray.cluster_resources()
available_resources = ray.available_resources()
print(f"1. Cluster resources: {cluster_resources}")
print(f"   Available: {available_resources}")


# 2. Get cluster node info
nodes = ray.nodes()
for node in nodes:
    print(f"2. Node: alive={node['Alive']}, "
          f"resources={node['Resources']}, "
          f"node_id={node['NodeID']}")


# 3. Namespace isolation (via actor, namespace is not valid for remote functions)
@ray.remote
class NSWorker:
    def get_ns(self):
        return ray.get_runtime_context().namespace


ns_worker = NSWorker.remote()
result = ray.get(ns_worker.get_ns.remote())
print(f"3. Namespace: {result}")


# 4. Job submission (requires running Ray cluster)
from ray.job_submission import JobSubmissionClient

try:
    client = JobSubmissionClient("http://127.0.0.1:8265")
    job_id = client.submit_job(
        entrypoint="python -c 'import ray; ray.init(); print(ray.cluster_resources())'",
    )
    print(f"4. Job submitted: {job_id}")
except Exception as e:
    print(f"4. Job submission client requires dashboard: {e}")


# 5. Auto-scaling info (for autoscaling clusters)
if "ray.util.scheduling_strategies" in dir():
    print("5. Auto-scaling: check cluster config for min/max workers")


# 6. Context and runtime info
ctx = ray.get_runtime_context()
print(f"6. Runtime context: "
      f"job_id={ctx.get_job_id()}, "
      f"node_id={ctx.get_node_id()}, "
      f"namespace={ctx.namespace}")


# 7. Cluster-level placement group - namespace scoped
from ray.util.placement_group import placement_group
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

pg = placement_group([{"CPU": 1}], name="cluster-pg", lifetime="detached")
ray.get(pg.ready())
print(f"7. Cluster placement group: {pg.id.hex()}")

ray.util.remove_placement_group(pg)
ray.shutdown()
