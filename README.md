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
