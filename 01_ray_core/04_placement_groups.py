"""
Ray Core: Placement Groups
==========================
Placement groups bundle resources across nodes for colocation
or spread tasks/actors across the cluster.
"""

import ray
from ray.util.placement_group import placement_group
from ray.util.scheduling_strategies import PlacementGroupSchedulingStrategy

ray.init(ignore_reinit_error=True)


# 1. PACK placement group (colocate on same node)
pg = placement_group([{"CPU": 2}, {"CPU": 2}], strategy="PACK")
ray.get(pg.ready())


@ray.remote(num_cpus=2)
def task_in_pg():
    import os
    return f"node: {os.uname().nodename}"


tasks = [
    task_in_pg.options(
        scheduling_strategy=PlacementGroupSchedulingStrategy(placement_group=pg)
    ).remote()
    for _ in range(2)
]
nodes = ray.get(tasks)
print(f"1. PACK placement group (all on same node): {nodes}")


# 2. SPREAD placement group (distribute across nodes)
pg_spread = placement_group([{"CPU": 2}, {"CPU": 2}], strategy="SPREAD")
ray.get(pg_spread.ready())

tasks = [
    task_in_pg.options(
        scheduling_strategy=PlacementGroupSchedulingStrategy(
            placement_group=pg_spread
        )
    ).remote()
    for _ in range(2)
]
nodes = ray.get(tasks)
print(f"2. SPREAD placement group: {nodes}")


# 3. STRICT_PACK: all bundles on the exact same node
pg_strict = placement_group([{"CPU": 2}, {"CPU": 2}], strategy="STRICT_PACK")
ray.get(pg_strict.ready())


@ray.remote(num_cpus=1)
class ColoActor:
    def node(self):
        import os
        return os.uname().nodename


actors = [
    ColoActor.options(
        scheduling_strategy=PlacementGroupSchedulingStrategy(
            placement_group=pg_strict
        )
    ).remote()
    for _ in range(2)
]
print(f"3. STRICT_PACK actors: {ray.get([a.node.remote() for a in actors])}")


# 4. Named placement group
pg_named = placement_group([{"CPU": 1}], name="my-pg", lifetime="detached")
ray.get(pg_named.ready())
print(f"4. Named placement group: id={pg_named.id.hex()}")


# 5. Cleanup
ray.util.remove_placement_group(pg)
ray.util.remove_placement_group(pg_spread)
ray.util.remove_placement_group(pg_strict)

ray.shutdown()
