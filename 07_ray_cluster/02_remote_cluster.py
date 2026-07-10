"""
Ray Cluster: Remote Cluster Connection
=======================================
Connect to an existing remote Ray cluster using ray.init(address=...).
Also demonstrates the cluster launcher YAML config pattern.
"""

import ray

# =============================================
# Pattern 1: Connect to an existing cluster
# =============================================
# ray.init(address="ray://<head-node-ip>:10001")
#
# Example:
# ray.init(
#     address="ray://my-cluster-head:10001",
#     namespace="my-app",
#     runtime_env={"pip": ["numpy", "pandas"]},
# )
#
# print("Connected to remote cluster")
# print(ray.cluster_resources())

print("Pattern 1: ray.init(address='ray://<ip>:10001') - commented out for safety")


# =============================================
# Pattern 2: Cluster launcher YAML (example YAML)
# =============================================
cluster_yaml = """
# cluster.yaml - Ray cluster on AWS
cluster_name: my-cluster
provider:
    type: aws
    region: us-west-2
    availability_zone: us-west-2a
auth:
    ssh_user: ubuntu
head_node:
    InstanceType: m5.large
    ImageId: ami-0abcdef1234567890
worker_nodes:
    InstanceType: m5.large
    ImageId: ami-0abcdef1234567890
    min_workers: 2
    max_workers: 10
"""
print(f"Pattern 2: Cluster YAML config\n{cluster_yaml}")


# =============================================
# Pattern 3: Kubernetes / KubeRay
# =============================================
kuberay_yaml = """
# KubeRay RayCluster CRD
apiVersion: ray.io/v1
kind: RayCluster
metadata:
    name: my-ray-cluster
spec:
    rayVersion: '2.30.0'
    headGroupSpec:
        serviceType: ClusterIP
        template:
            spec:
                containers:
                  - name: ray-head
                    image: rayproject/ray:2.30.0
                    resources:
                        requests:
                            cpu: 1
                            memory: 4Gi
    workerGroupSpecs:
      - groupName: cpu-group
        replicas: 3
        template:
            spec:
                containers:
                  - name: ray-worker
                    image: rayproject/ray:2.30.0
                    resources:
                        requests:
                            cpu: 2
                            memory: 8Gi
"""
print(f"Pattern 3: KubeRay config\n{kuberay_yaml}")


# =============================================
# Pattern 4: Using ray status and ray list
# =============================================
# These are CLI commands, run from terminal:
#   ray status         - show cluster status
#   ray list nodes     - list all nodes
#   ray list jobs      - list job submissions
#   ray list actors    - list running actors
#
# Equivalent Python:
if ray.is_initialized():
    nodes = ray.nodes()
    print(f"Connected nodes: {len([n for n in nodes if n['Alive']])}")

print("\nPattern 4: ray status / ray list commands - run from terminal")


# =============================================
# Pattern 5: Resource isolation via scheduling strategies
# =============================================
# Labels and affinity (requires cluster with node labels)
#
# @ray.remote
# def labeled_task():
#     return "runs on labeled node"
#
# labeled_task.options(
#     scheduling_strategy="SPREAD"
# ).remote()

print("Pattern 5: Scheduling strategies - SPREAD, PACK, etc.")

ray.shutdown()
