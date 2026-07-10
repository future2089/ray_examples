"""
Ray Tune + Ray Train Integration
=================================
Combine hyperparameter tuning with distributed training.
"""

import ray
from ray import tune
from ray.tune import Tuner, TuneConfig
from ray.train import ScalingConfig
from ray.train.torch import TorchTrainer
import torch.nn as nn
import torch

ray.init(ignore_reinit_error=True)


class SimpleModel(nn.Module):
    def __init__(self, hidden_size):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(10, hidden_size),
            nn.ReLU(),
            nn.Linear(hidden_size, 1),
        )

    def forward(self, x):
        return self.net(x)


def train_func(config):
    model = SimpleModel(config["hidden_size"])
    optimizer = torch.optim.SGD(model.parameters(), lr=config["lr"])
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


# Tune over hyperparameters, each trial uses distributed training
tuner = Tuner(
    TorchTrainer(
        train_func,
        scaling_config=ScalingConfig(num_workers=2, use_gpu=False),
    ),
    param_space={
        "train_loop_config": {
            "lr": tune.loguniform(1e-4, 1e-1),
            "hidden_size": tune.choice([32, 64, 128]),
        },
    },
    tune_config=TuneConfig(
        metric="loss",
        mode="min",
        num_samples=6,
    ),
)
results = tuner.fit()
best = results.get_best_result(metric="loss", mode="min")
print(f"Best trial: config={best.config}, loss={best.metrics['loss']}")

ray.shutdown()
