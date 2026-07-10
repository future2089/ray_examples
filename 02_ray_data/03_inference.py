"""
Ray Data: Batch Inference
=========================
Use map_batches with a predictor class to run distributed model inference.
"""

import ray
import numpy as np
from typing import Dict

ray.init(ignore_reinit_error=True)

# Create synthetic data
ds = ray.data.from_items([{"image": np.random.rand(3, 32, 32).astype(np.float32)}
                          for _ in range(100)])


# 1. Stateless predictor via map_batches
class DummyPredictor:
    def __call__(self, batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
        batch["pred"] = np.ones((len(batch["image"]), 10), dtype=np.float32)
        return batch


predictions = ds.map_batches(DummyPredictor, batch_format="numpy", batch_size=16)
print(f"1. Batch inference: {predictions.take(2)}")


# 2. With ActorPoolStrategy (stateful predictors)
from ray.data import ActorPoolStrategy


class ModelPredictor:
    def __init__(self):
        self.model = lambda x: np.ones((x.shape[0], 10), dtype=np.float32)

    def __call__(self, batch: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
        batch["pred"] = self.model(batch["image"])
        return batch


predictions = ds.map_batches(
    ModelPredictor,
    compute=ActorPoolStrategy(size=2),
    batch_format="numpy",
    batch_size=16,
)
print(f"2. ActorPool inference: {predictions.take(2)}")


# 3. Splitting dataset for distributed training
train_ds, test_ds = ds.split_proportionately([0.8])
print(f"3. Split: train={train_ds.count()}, test={test_ds.count()}")


# 4. Iterate over batches
for batch in ds.iter_batches(batch_format="numpy", batch_size=10):
    print(f"4. Batch shape: {batch['image'].shape}")
    break


# 5. Streaming
ds2 = ray.data.from_items([{"id": i} for i in range(100)])
for row in ds2.iter_rows():
    print(f"5. Streaming row: {row}")
    break

ray.shutdown()
