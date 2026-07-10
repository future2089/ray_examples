"""
Ray Tune: Hyperparameter Tuning
================================
Ray Tune scales hyperparameter search across a cluster with minimal code changes.
"""

import ray
from ray import tune
from ray.tune import Tuner, TuneConfig
from ray.tune.schedulers import ASHAScheduler, PopulationBasedTraining
from ray.tune.search.optuna import OptunaSearch
import numpy as np

ray.init(ignore_reinit_error=True)


# 1. Basic function-based tuning
def train_fn(config):
    import time
    # Simulate training
    for epoch in range(10):
        time.sleep(0.1)
        score = (
            - (config["lr"] - 0.01) ** 2
            - (config["batch_size"] - 32) ** 2 / 1000
            + epoch * 0.01
        )
        tune.report({"score": score, "epoch": epoch})


tuner = Tuner(
    train_fn,
    param_space={
        "lr": tune.loguniform(1e-4, 1e-1),
        "batch_size": tune.choice([16, 32, 64]),
    },
    tune_config=TuneConfig(
        metric="score",
        mode="max",
        num_samples=10,
    ),
)
results = tuner.fit()
best = results.get_best_result(metric="score", mode="max")
print(f"1. Basic tuning: best config={best.config}, score={best.metrics['score']}")


# 2. ASHA scheduler (early stopping)
tuner = Tuner(
    train_fn,
    param_space={
        "lr": tune.loguniform(1e-4, 1e-1),
        "batch_size": tune.choice([16, 32, 64]),
    },
    tune_config=TuneConfig(
        metric="score",
        mode="max",
        num_samples=20,
        scheduler=ASHAScheduler(
            time_attr="epoch",
            max_t=10,
            grace_period=3,
            reduction_factor=2,
        ),
    ),
)
results = tuner.fit()
best = results.get_best_result(metric="score", mode="max")
print(f"2. ASHA: best config={best.config}, score={best.metrics['score']}")


# 3. Optuna search algorithm (requires optuna installed)
try:
    tuner = Tuner(
        train_fn,
        param_space={
            "lr": tune.loguniform(1e-4, 1e-1),
            "batch_size": tune.choice([16, 32, 64]),
        },
        tune_config=TuneConfig(
            metric="score",
            mode="max",
            num_samples=10,
            search_alg=OptunaSearch(),
        ),
    )
    results = tuner.fit()
    best = results.get_best_result(metric="score", mode="max")
    print(f"3. Optuna: best config={best.config}, score={best.metrics['score']}")
except (ImportError, AssertionError):
    print("3. Optuna: skipped (optuna not installed)")


# 4. Population Based Training (PBT)
def train_pbt_fn(config):
    import time
    lr = config["lr"]
    for epoch in range(10):
        time.sleep(0.1)
        score = -(lr - 0.01) ** 2 + epoch * 0.01
        tune.report({"score": score, "lr": lr})


tuner = Tuner(
    train_pbt_fn,
    param_space={"lr": tune.loguniform(1e-4, 1e-1)},
    tune_config=TuneConfig(
        metric="score",
        mode="max",
        num_samples=4,
        scheduler=PopulationBasedTraining(
            time_attr="training_iteration",
            perturbation_interval=3,
            hyperparam_mutations={"lr": tune.loguniform(1e-4, 1e-1)},
        ),
    ),
)
results = tuner.fit()
print(f"4. PBT: best score={results.get_best_result().metrics['score']}")


# 5. Grid search
tuner = Tuner(
    train_fn,
    param_space={
        "lr": tune.grid_search([0.001, 0.01, 0.1]),
        "batch_size": tune.grid_search([16, 32]),
    },
    tune_config=TuneConfig(metric="score", mode="max"),
)
results = tuner.fit()
print(f"5. Grid search: {results.num_errors} errors, {len(results)} trials")


# 6. Result analysis
for i, result in enumerate(results):
    print(f"   Trial {i}: config={result.config}, score={result.metrics['score']}")

ray.shutdown()
