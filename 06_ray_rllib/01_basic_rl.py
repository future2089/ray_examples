"""
Ray RLlib: Scalable Reinforcement Learning
==========================================
RLlib provides distributed RL algorithms with a unified API.
"""

import ray
from ray.rllib.algorithms.ppo import PPOConfig

ray.init(ignore_reinit_error=True)


def get_reward(result):
    """Extract episode reward mean from RLlib result (different versions vary)."""
    for key in ['env_runners', 'evaluation', 'sampler_results']:
        if key in result and 'episode_reward_mean' in result[key]:
            return result[key]['episode_reward_mean']
    if 'episode_reward_mean' in result:
        return result['episode_reward_mean']
    return result.get('env_runners', {}).get('episode_reward_mean', 0.0)


# 1. Basic PPO training
config = (
    PPOConfig()
    .environment("CartPole-v1")
    .env_runners(num_env_runners=1)
    .training(
        gamma=0.99,
        lr=0.001,
        train_batch_size_per_learner=4000,
    )
    .resources(num_gpus=0)
)

algo = config.build_algo()
for i in range(5):
    result = algo.train()
    print(f"1. PPO iteration {i}: "
          f"episode_reward_mean={get_reward(result):.2f}")

algo.stop()


# 2. Training with checkpoint
config = (
    PPOConfig()
    .environment("CartPole-v1")
    .env_runners(num_env_runners=1)
    .training(lr=0.001, train_batch_size_per_learner=2000)
    .resources(num_gpus=0)
)

algo = config.build_algo()
for i in range(3):
    result = algo.train()

checkpoint = algo.save()
print(f"2. Checkpoint saved at: {checkpoint}")

algo.stop()


# 3. Custom configuration - different algorithm
from ray.rllib.algorithms.dqn import DQNConfig

config = (
    DQNConfig()
    .environment("CartPole-v1")
    .env_runners(num_env_runners=0)
    .training(lr=0.001)
    .resources(num_gpus=0)
)

algo = config.build_algo()
for i in range(3):
    result = algo.train()
    print(f"3. DQN iteration {i}: "
          f"episode_reward_mean={get_reward(result):.2f}")

algo.stop()


# 4. Custom environment
from gymnasium import Env
from gymnasium.spaces import Discrete, Box
import numpy as np


class SimpleCorridor(Env):
    def __init__(self, config=None):
        self.end_pos = config.get("corridor_length", 10) if config else 10
        self.action_space = Discrete(2)
        self.observation_space = Box(0.0, self.end_pos, shape=(1,), dtype=np.float32)
        self.pos = 0

    def reset(self, *, seed=None, options=None):
        self.pos = 0
        return np.array([self.pos], dtype=np.float32), {}

    def step(self, action):
        self.pos += 1 if action == 1 else -1
        self.pos = max(0, min(self.pos, self.end_pos))
        terminated = self.pos >= self.end_pos
        reward = 1.0 if terminated else 0.0
        return np.array([self.pos], dtype=np.float32), reward, terminated, False, {}


config = (
    PPOConfig()
    .environment(SimpleCorridor, env_config={"corridor_length": 5})
    .env_runners(num_env_runners=1)
    .training(lr=0.001, train_batch_size_per_learner=2000)
    .resources(num_gpus=0)
)

algo = config.build_algo()
for i in range(3):
    result = algo.train()
    print(f"4. Custom env iteration {i}: "
          f"episode_reward_mean={get_reward(result):.2f}")

algo.stop()


# 5. Multi-agent config demonstration
from ray.rllib.algorithms.ppo import PPOConfig as PPOConfigMA

config = PPOConfigMA()
config.multi_agent(
    policies={
        "policy_0": (None, None, None, {}),
        "policy_1": (None, None, None, {}),
    },
    policy_mapping_fn=lambda agent_id, episode, **kwargs: f"policy_{agent_id}",
)
print(f"5. Multi-agent configured with {len(config.policies)} policies")
print("   (requires a multi-agent env like MultiAgentCartPole for actual training)")

ray.shutdown()
