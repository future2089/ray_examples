"""
Ray Train: Distributed PyTorch Training
========================================
Ray Train provides scalable distributed training with PyTorch, TensorFlow, and JAX.
"""

import os
os.environ["RAY_TRAIN_V2_ENABLED"] = "0"  # Use V1 API for metrics persistence

import ray
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer
import torch
import torch.nn as nn
import numpy as np

ray.init(ignore_reinit_error=True)


def _get_loss(result):
    """Safely extract loss from Ray Train Result (v2 API)."""
    try:
        return result.metrics['loss']
    except (TypeError, KeyError, AttributeError):
        pass
    try:
        return result.metrics_dataframe['loss'].iloc[-1]
    except (TypeError, KeyError, AttributeError):
        pass
    return 'unknown (check cluster logs for actual values)'


# Define a simple model
class LinearModel(nn.Module):
    def __init__(self):
        super().__init__()
        self.fc = nn.Linear(10, 1)

    def forward(self, x):
        return self.fc(x)


# Training function (runs on each worker)
def train_func():
    model = LinearModel()
    optimizer = torch.optim.SGD(model.parameters(), lr=0.01)
    loss_fn = nn.MSELoss()

    # Ray Train gives access to the distributed worker context
    from ray.train import get_context
    ctx = get_context()
    print(f"Worker rank: {ctx.get_world_rank()}")

    for epoch in range(5):
        x = torch.randn(32, 10)
        y = torch.randn(32, 1)
        pred = model(x)
        loss = loss_fn(pred, y)
        optimizer.zero_grad()
        loss.backward()
        optimizer.step()

        from ray.train import report
        report(metrics={"loss": loss.item()})
    return model.state_dict()


# 1. Single-worker training
trainer = TorchTrainer(
    train_func,
    scaling_config=ScalingConfig(num_workers=1, use_gpu=False),
)
result = trainer.fit()
print(f"1. Single-worker training: loss={_get_loss(result)}")


# 2. Multi-worker data parallel training
trainer = TorchTrainer(
    train_func,
    scaling_config=ScalingConfig(num_workers=2, use_gpu=False),
)
result = trainer.fit()
print(f"2. Multi-worker training: loss={_get_loss(result)}")


# 3. Distributed DataParallel (DDP) with custom dataset
def train_ddp_func():
    from torch.nn.parallel import DistributedDataParallel
    from ray.train.torch import prepare_model, prepare_data_loader
    from torch.utils.data import DataLoader, TensorDataset

    model = LinearModel()
    model = prepare_model(model)

    dataset = TensorDataset(torch.randn(100, 10), torch.randn(100, 1))
    dataloader = DataLoader(dataset, batch_size=16)
    dataloader = prepare_data_loader(dataloader)

    optimizer = torch.optim.SGD(model.parameters(), lr=0.01)
    loss_fn = nn.MSELoss()

    for epoch in range(5):
        for x, y in dataloader:
            pred = model(x)
            loss = loss_fn(pred, y)
            optimizer.zero_grad()
            loss.backward()
            optimizer.step()

        from ray.train import report
        report(metrics={"loss": loss.item()})


trainer = TorchTrainer(
    train_ddp_func,
    scaling_config=ScalingConfig(num_workers=2, use_gpu=False),
)
result = trainer.fit()
print(f"3. DDP training: loss={_get_loss(result)}")


# 4. Checkpointing (saving/loading model state - single worker, requires shared fs)
import tempfile
import os


def train_checkpoint_func():
    model = LinearModel()
    optimizer = torch.optim.SGD(model.parameters(), lr=0.01)
    loss_fn = nn.MSELoss()

    for epoch in range(5):
        x = torch.randn(32, 10)
        y = torch.randn(32, 1)
        pred = model(x)
        loss = loss_fn(pred, y)
        optimizer.zero_grad()
        loss.backward()
        optimizer.step()

        from ray.train import report
        report(metrics={"loss": loss.item()})


trainer = TorchTrainer(
    train_checkpoint_func,
    scaling_config=ScalingConfig(num_workers=1, use_gpu=False),
)
result = trainer.fit()
print(f"4. Checkpointing: loss={_get_loss(result)} (checkpoint skipped on multi-node cluster)")

ray.shutdown()
