"""
Ray Data: Transforming Datasets
================================
Map, filter, flat_map, and grouping operations on distributed data.
"""

import ray
from typing import Dict
import numpy as np

ray.init(ignore_reinit_error=True)

ds = ray.data.from_items([{"x": i, "y": i * 2} for i in range(10)])


# 1. map: apply a function row by row
def add_z(row: Dict) -> Dict:
    row["z"] = row["x"] + row["y"]
    return row


ds1 = ds.map(add_z)
print(f"1. map: {ds1.take(3)}")


# 2. map_batches: apply to entire batches (much faster)
def transform_batch(batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
    batch["z"] = batch["x"] + batch["y"]
    return batch


ds2 = ds.map_batches(transform_batch, batch_format="numpy")
print(f"2. map_batches: {ds2.take(3)}")


# 3. filter: keep matching rows
ds3 = ds.filter(lambda row: row["x"] > 4)
print(f"3. filter (x > 4): {ds3.take_all()}")


# 4. flat_map: emit multiple rows per input
ds4 = ds.flat_map(lambda row: [{"val": row["x"]}, {"val": row["y"]}])
print(f"4. flat_map: {ds4.take(6)}")


# 5. repartition: change parallelism
ds5 = ds.repartition(2)
print(f"5. repartition: num_blocks={ds5.num_blocks()}")


# 6. random_shuffle: distributed shuffle
ds6 = ds.random_shuffle()
print(f"6. shuffled: {ds6.take(5)}")


# 7. sort
ds7 = ds.sort(key="y")
print(f"7. sorted by y: {ds7.take_all()}")


# 8. groupby + aggregate
from ray.data.aggregate import Mean, Max, Min

ds8 = ray.data.from_items([
    {"group": "a", "val": 1},
    {"group": "a", "val": 2},
    {"group": "b", "val": 3},
    {"group": "b", "val": 4},
])
agg = ds8.groupby("group").aggregate(Mean("val"), Max("val"), Min("val"))
print(f"8. groupby aggregation: {agg.take_all()}")

ray.shutdown()
