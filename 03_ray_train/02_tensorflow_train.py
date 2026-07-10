"""
Ray Train: Distributed TensorFlow/Keras Training
=================================================
"""

import ray
from ray.train import ScalingConfig
from ray.train.tensorflow import TensorflowTrainer
import tensorflow as tf
import numpy as np

ray.init(ignore_reinit_error=True)


def build_model():
    model = tf.keras.Sequential([
        tf.keras.layers.Dense(64, activation="relu", input_shape=(10,)),
        tf.keras.layers.Dense(1),
    ])
    model.compile(
        optimizer=tf.keras.optimizers.Adam(0.01),
        loss=tf.keras.losses.MeanSquaredError(),
    )
    return model


# 1. Single-worker TF training
def train_func():
    strategy = tf.distribute.MirroredStrategy()
    with strategy.scope():
        model = build_model()

    x = np.random.randn(100, 10).astype(np.float32)
    y = np.random.randn(100, 1).astype(np.float32)

    model.fit(x, y, epochs=5, batch_size=16, verbose=0)

    from ray.train import report
    report(metrics={"loss": float(model.evaluate(x, y, verbose=0))})


trainer = TensorflowTrainer(
    train_func,
    scaling_config=ScalingConfig(num_workers=1, use_gpu=False),
)
result = trainer.fit()
print(f"1. TF single-worker: loss={result.metrics['loss']}")


# 2. Multi-worker TF training
trainer = TensorflowTrainer(
    train_func,
    scaling_config=ScalingConfig(num_workers=2, use_gpu=False),
)
result = trainer.fit()
print(f"2. TF multi-worker: loss={result.metrics['loss']}")


# 3. TF with Ray Data integration
def train_data_func():
    from ray.train.tensorflow import prepare_dataset_shard
    import ray.train as train

    strategy = tf.distribute.MirroredStrategy()
    with strategy.scope():
        model = build_model()

    dataset = train.get_dataset_shard("train")
    tf_dataset = prepare_dataset_shard(
        dataset.to_tf(feature_columns=["x"], label_column="y", batch_size=16)
    )

    model.fit(tf_dataset, epochs=3, verbose=0)

    from ray.train import report
    report(metrics={"loss": 0.0})


train_dataset = ray.data.from_items([
    {"x": np.random.randn(10).astype(np.float32), "y": np.random.randn(1).astype(np.float32)}
    for _ in range(100)
])

trainer = TensorflowTrainer(
    train_data_func,
    scaling_config=ScalingConfig(num_workers=1, use_gpu=False),
    datasets={"train": train_dataset},
)
result = trainer.fit()
print(f"3. TF with Ray Data: loss={result.metrics['loss']}")

ray.shutdown()
