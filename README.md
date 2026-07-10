# Ray Examples by Module

本工程参照 Ray 官方文档 (https://docs.ray.io) 各功能模块，按模块整理 Ray 的使用样例代码。

## 目录结构

```
ray_examples/
├── 01_ray_core/          # Ray Core 核心抽象
│   ├── 01_tasks.py       # 远程任务 (Tasks)
│   ├── 02_actors.py      # 有状态 Actor
│   ├── 03_objects.py     # 对象存储 (Object Store)
│   └── 04_placement_groups.py  # 放置组 (Placement Groups)
├── 02_ray_data/          # Ray Data 分布式数据处理
│   ├── 01_create_dataset.py    # 创建 Dataset
│   ├── 02_transform.py         # 数据变换 (map/filter/groupby)
│   └── 03_inference.py         # 批量推理
├── 03_ray_train/         # Ray Train 分布式训练
│   ├── 01_basic_pytorch_train.py   # PyTorch 分布式训练
│   └── 02_tensorflow_train.py      # TensorFlow 分布式训练
├── 04_ray_tune/          # Ray Tune 超参数调优
│   ├── 01_hyperparameter_tuning.py # 超参数搜索
│   └── 02_integration_tune_train.py# Tune + Train 集成
├── 05_ray_serve/         # Ray Serve 模型服务
│   ├── 01_basic_serve.py          # 基础部署
│   └── 02_serve_pipeline.py       # 推理管线 (DAG)
├── 06_ray_rllib/         # Ray RLlib 强化学习
│   └── 01_basic_rl.py             # PPO/DQN/自定义环境/多智能体
├── 07_ray_cluster/       # Ray Cluster 集群管理
│   ├── 01_cluster_basics.py       # 集群信息/命名空间/PlacementGroup
│   └── 02_remote_cluster.py       # 远程连接/KubeRay 配置
├── 08_ray_runtime_env/   # Runtime Environment 依赖管理
│   └── 01_runtime_env_basics.py   # pip/conda/env_vars/working_dir
├── requirements.txt
└── README.md
```

## Ray 模块概览

| 模块 | 用途 | 官方文档 |
|------|------|----------|
| **Ray Core** | 分布式计算核心: Tasks、Actors、Objects、Placement Groups | [docs.ray.io/ray-core](https://docs.ray.io/en/latest/ray-core/walkthrough.html) |
| **Ray Data** | 可扩展的分布式数据处理 (加载/变换/批推理) | [docs.ray.io/data](https://docs.ray.io/en/latest/data/data.html) |
| **Ray Train** | 分布式训练 (PyTorch DDP / TensorFlow / Horovod / JAX) | [docs.ray.io/train](https://docs.ray.io/en/latest/train/train.html) |
| **Ray Tune** | 超参数调优 (ASHA/PBT/BayesOpt/Grid/Random) | [docs.ray.io/tune](https://docs.ray.io/en/latest/tune/index.html) |
| **Ray Serve** | 模型服务部署 (HTTP/Python Handle/管线/AutoScale) | [docs.ray.io/serve](https://docs.ray.io/en/latest/serve/index.html) |
| **Ray RLlib** | 强化学习 (PPO/DQN/IMPALA/多智能体/自定义环境) | [docs.ray.io/rllib](https://docs.ray.io/en/latest/rllib/index.html) |
| **Ray Cluster** | 集群部署与管理 (AWS/GCP/Azure/KubeRay) | [docs.ray.io/cluster](https://docs.ray.io/en/latest/cluster/getting-started.html) |
| **Runtime Env** | 运行时环境隔离 (pip/conda/working_dir/env_vars) | [docs.ray.io/runtime-env](https://docs.ray.io/en/latest/ray-core/handling-dependencies.html) |

## 使用方式

```bash
# 安装依赖
pip install -r requirements.txt

# 运行单个样例（需在项目根目录）
python ray_examples/01_ray_core/01_tasks.py

# 注意: Ray Serve 样例需要 ray start --head 或 serve.start()
# 注意: RLlib 样例需要安装 gymnasium
```

## 远程集群批量测试

提供批量提交脚本 `batch_submit.py`，一键向远程 Ray 集群提交所有已验证的样例：

```bash
# 设置集群地址
set RAY_ADDRESS=http://<cluster-ip>:8265

# 逐个提交并等待每个脚本运行完成
python batch_submit.py --wait

# 仅提交不等待（后台运行后统一查看状态）
python batch_submit.py

# 提交单个脚本
python batch_submit.py --script 06_ray_rllib/01_basic_rl.py --wait

# 设置超时时间（秒）
python batch_submit.py --wait --timeout 600
```

### 已验证的脚本（在 Ray 2.52.0 双节点集群上全部通过）

| 脚本 | 说明 | 状态 |
|------|------|------|
| `01_ray_core/01_tasks.py` | 远程 Tasks | ✅ |
| `01_ray_core/02_actors.py` | 有状态 Actors | ✅ |
| `01_ray_core/03_objects.py` | 对象存储 | ✅ |
| `01_ray_core/04_placement_groups.py` | 放置组 | ✅ |
| `02_ray_data/01_create_dataset.py` | 创建 Dataset | ✅ |
| `02_ray_data/02_transform.py` | 数据变换 | ✅ |
| `02_ray_data/03_inference.py` | 批量推理 | ✅ |
| `03_ray_train/01_basic_pytorch_train.py` | PyTorch 分布式训练 | ✅ |
| `04_ray_tune/01_hyperparameter_tuning.py` | 超参数搜索 | ✅ |
| `04_ray_tune/02_integration_tune_train.py` | Tune + Train 集成 | ✅ |
| `06_ray_rllib/01_basic_rl.py` | PPO/DQN/自定义环境 | ✅ |
| `07_ray_cluster/01_cluster_basics.py` | 集群信息 | ✅ |
| `08_ray_runtime_env/01_runtime_env_basics.py` | 运行时环境 | ✅ |

### 暂未包含的脚本

| 脚本 | 原因 |
|------|------|
| `03_ray_train/02_tensorflow_train.py` | 集群未安装 TensorFlow |
| `05_ray_serve/01_basic_serve.py` | `serve.start()` + `await` 需要适配 asyncio 运行环境 |
| `05_ray_serve/02_serve_pipeline.py` | 同上 |
| `07_ray_cluster/02_remote_cluster.py` | 仅配置展示，无可执行入口 |

### 修复记录（Ray 2.52.0 API 兼容）

- **Train V2 指标**: 设置 `RAY_TRAIN_V2_ENABLED=0` 回退 V1 API，解决 `result.metrics` 为 None
- **RLlib KeyError**: `result['env_runners']['episode_reward_mean']` 兼容不同版本结果键
- **RLlib `.build()`**: 2.52.0 改用 `.build_algo()`
- **Placement Group**: bundle CPU 数量对齐任务需求（2 CPU/bundle）
- **Named Actor**: `ray.get_actor()` 前需等待 Actor 就绪
- **NodeID**: `.hex()` 方法移除，改用直接字符串

## Ray 核心概念速记

```
@ray.remote           # 装饰器: 把函数/类变成分布式任务/Actor
func.remote()         # 异步提交任务，返回 ObjectRef
ray.get(ref)          # 阻塞获取结果
ray.put(obj)          # 把对象放入分布式对象存储，返回 ObjectRef
ray.wait(refs)        # 等待部分 ref 就绪
ray.cancel(ref)       # 取消任务
```

## 参考

- [Ray Official Documentation](https://docs.ray.io)
- [Ray GitHub](https://github.com/ray-project/ray)
- [Ray Examples Gallery](https://docs.ray.io/en/latest/ray-overview/examples.html)
