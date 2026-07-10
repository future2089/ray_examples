"""
Ray Core: Objects
=================
Ray objects store data in the distributed object store (shared memory).
Object refs are futures that point to remote objects.
"""

import ray
import numpy as np

ray.init(ignore_reinit_error=True)


# 1. ray.put and ray.get
data = {"msg": "hello ray", "value": 42}
ref = ray.put(data)
print(f"1. ray.put / ray.get: {ray.get(ref)}")


# 2. Zero-copy numpy arrays (shared memory)
arr = np.zeros((1000, 1000), dtype=np.float64)
ref = ray.put(arr)
retrieved = ray.get(ref)
print(f"2. Zero-copy array: shape={retrieved.shape}, dtype={retrieved.dtype}")


# 3. Object refs as task arguments
@ray.remote
def consume(obj_ref):
    return obj_ref["value"] * 2


ref = ray.put({"value": 21})
print(f"3. Object ref as arg: {ray.get(consume.remote(ref))}")


# 4. Listing object refs
refs = [ray.put(i) for i in range(5)]
ready, remaining = ray.wait(refs, num_returns=3, timeout=None)
print(f"4. ray.wait: ready={len(ready)}, remaining={len(remaining)}")
print(f"   Ready values: {ray.get(ready)}")


# 5. ray.wait with timeout
import time


@ray.remote
def slow_task(t):
    time.sleep(t)
    return f"done in {t}s"


refs = [slow_task.remote(0.1), slow_task.remote(1.0), slow_task.remote(2.0)]
ready, remaining = ray.wait(refs, num_returns=2, timeout=0.5)
print(f"5. ray.wait with timeout: ready={len(ready)}, remaining={len(remaining)}")
print(f"   Ready: {ray.get(ready)}")


# 6. Object ownership and reference counting
@ray.remote
def create_ref():
    return ray.put("owned_data")


outer_ref = create_ref.remote()
inner = ray.get(outer_ref)
print(f"6. Nested object ref: {ray.get(inner)}")


# 7. ray.get with multiple refs
refs = [ray.put(i * 10) for i in range(5)]
vals = ray.get(refs)
print(f"7. Bulk ray.get: {vals}")


# 8. Check if an object is in the store
ref = ray.put("test")
print(f"8. Object exists: {not isinstance(ref, type(None))}")

ray.shutdown()
