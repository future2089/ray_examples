"""
Ray Train: Distributed PyTorch Training
========================================
Ray Train provides scalable distributed training with PyTorch, TensorFlow, and JAX.
"""

import ray
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer
import torch
import torch.nn as nn
import numpy as np

ray.init(ignore_reinit_error=True)


def _get_loss(result):
    """Safely extract loss from Ray Train Result (API differs by version)."""
    if result.metrics is not None:
        return result.metrics['loss']
    if result.metrics_dataframe is not None:
        return result.metrics_dataframe['loss'].iloc[-1]
    return 'unknown'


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


# 4. Checkpointing
from ray.train import Checkpoint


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
        checkpoint = Checkpoint.from_dict({"model_state": model.state_dict()})
        report(metrics={"loss": loss.item()}, checkpoint=checkpoint)


trainer = TorchTrainer(
    train_checkpoint_func,
    scaling_config=ScalingConfig(num_workers=1, use_gpu=False),
)
result = trainer.fit()
best_checkpoint = result.best_checkpoints
print(f"4. Checkpointing: {len(best_checkpoint)} checkpoints saved")

ray.shutdown()
