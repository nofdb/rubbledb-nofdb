# RubbleDB: CPU-Efficient Replication with NVMe-oF
## Abstract
Due to the need to perform expensive background compaction operations, the CPU is often a performance bottleneck of persistent key-value stores. In the case of replicated storage systems, which contain multiple identical copies of the data, we make the observation that CPU can be traded off for spare network bandwidth. Compactions can be executed only once, on one of the nodes, and the already-compacted data can be shipped to the other nodes’ disks, saving them significant CPU time. In order to further drive down total CPU consumption, the file replication protocol can leverage NVMe-oF, a networked storage protocol that can offload the network and storage datapaths entirely to the NIC, requiring zero involvement from the target node’s CPU. However, since NVMe-oF is a one-sided protocol, if used naively, it can easily cause data corruption or data loss at the target nodes.

We design RubbleDB, the first key-value store that takes advantage of NVMe-oF for efficient replication. RubbleDB introduces several novel design mechanisms that address the challenges of using NVMe-oF for replicated data, including pre-allocation of static files, a novel file metadata mapping mechanism, and a new method that enforces the order of applying version edits across replicas. These ideas can be applied to other settings beyond key-value stores, such as distributed file and backup systems. We implement RubbleDB on top of RocksDB and show it provides consistent CPU savings and increases throughput by up to 1.9× and reduces tail latency by up to 93.4% for write-heavy workloads, compared to replicated key-value stores, such as ZippyDB, which conduct compactions on all replica nodes.

## Setup
### 0. Overview
We have prepared a script `rocksdb/rubble/setup.sh` to automatically set up everything on a CloudLab experiment. To use this script, please create an experiment with `r650` or `r6525` nodes as workers. The number of worker nodes equals to the replication factor (RF). For example, if you would like to run experiments under RF=3, three `r650` or `r6525` nodes are needed. Besides, we need to add a client node to the experiment of any type. For simplicity, we use the the same type `r650` for both worker and client nodes to show the case of RF=3 below.

### 1. Create a CloudLab experiment
Initiate a CloudLab experiment from [here](https://www.cloudlab.us/instantiate.php). The specific exepriment configuration is:
- Profile: `small-lan`
- Number of Nodes: `4`
- Select OS image: `UBUNTU 20.04`
- Optional physical node type: `r650`

Once the experiment is ready, you will see a status page as below showing the ID and hostname for each node. For example, `node0`'s hostname is `clnode257.clemson.cloudlab.us`.

![Experiment Example](./assets/experiment.jpg)

### 2. Set up the environment remotely
Run the `setup.sh` script **_from your laptop_** to handle all the burden like NVMe-oF configuration, dependency installation, and code compilation:

```bash
bash setup.sh [your_cloudlab_username] [is_mlnx] [shard_num] [hostnames]
```

- is_mlnx: 0 or 1 to indicate wheather the NIC is Mellanox or not. Both `r650` and `r6525` uses Mellanox NICs, so use 1 here.
- shard_num: number of data partition in RubbleDB. Since we would like to evenly spread the workload on all nodes, use a multiple of RF here, e.g., 3, 6, or 9.
- hostnames: the hostname for each node we see in the experiment status, e.g., `clnode257.clemson.cloudlab.us`.
  
As an example, the complete command for a three-shard experiment is:
```bash
bash setup.sh haoyuli 1 3 clnode257.clemson.cloudlab.us clnode258.clemson.cloudlab.us clnode271.clemson.cloudlab.us clnode256.clemson.cloudlab.us
```

This scripts take ~30 minutes to finish. If everything goes smoothly, you will see a message `Done!` printed in the end.

## Run
If you follow the above steps, `node0` will be the client, where we can initiate the evaluation. Now we need to ssh into `node0`:

```bash
ssh haoyuli@clnode257.clemson.cloudlab.us
sudo su
cd /root/YCSB/
bash eval.sh [phase] [workload] [qps] [log_suffix] [client_num] [mode] [shard_num] [replication_factor]
```
- phase: `load` or `run`, corresponding to the load or run phase in YCSB
- workload: a-g, corresponding to YCSB workload a-g
- qps: request per second
- log_suffix: the log will be saved as ycsb-[log_suffix].log
- client_num: the number of parallel YCSB client threads
- mode: `rubble` or `baseline`
- shard_num: same as the previous definition
- replication_factor: same as above

To run a loading phase followed by running workload A:

```bash
bash eval.sh load a 100000 rubble-offload-load 4 rubble 3 3
bash eval.sh run a 80000 rubble-offload-a 4 rubble 3 3
```

## Citation
```
@inproceedings{li2023rubbledb,
  title={$\{$RubbleDB$\}$:$\{$CPU-Efficient$\}$ Replication with $\{$NVMe-oF$\}$},
  author={Li, Haoyu and Jiang, Sheng and Chen, Chen and Raina, Ashwini and Zhu, Xingyu and Luo, Changxu and Cidon, Asaf},
  booktitle={2023 USENIX Annual Technical Conference (USENIX ATC 23)},
  pages={689--703},
  year={2023}
}
```

## NoFDB Import Notes

This repository is the NoFDB-managed RubbleDB baseline used by the NoFDB evaluation harness. It intentionally flattens the original RubbleDB wrapper and its two submodules into one repository, so `YCSB/` and `rocksdb/` are normal source directories rather than nested Git submodules.

### Imported Revisions

- Wrapper: `CS0522/rubbledb-modified@6c872b9d873395c7647018fbcfa454e0c0b6d0c8`
- Upstream wrapper baseline: `lei-houjyu/RubbleDB@860435e`
- YCSB source: `CS0522/YCSB-rubbledb@022d7c849de085ad3cc5c2051d416411727bc51f`
- Upstream YCSB baseline: `lei-houjyu/YCSB@b5697b48e28035cbe63bcf7b99a8e6420fd50618`
- RocksDB/Rubble source: `CS0522/rocksdb-rubbledb@4bf275305bd8f827c8d897c814dcd43f3a4ddaf1`
- Upstream RocksDB/Rubble baseline: `lei-houjyu/rocksdb@db27685fc12233fa3efb01b7b86aec5a042f7eda`

The `CS0522/YCSB-rubbledb` `rubble` branch has later commits after `022d7c8`; this import follows the exact commit pinned by `rubbledb-modified`, not the branch head.

### NoFDB-Required Changes

The imported YCSB version changes the original RubbleDB benchmark path to better match NoFDB experiments:

- Sets `DB.BATCHSIZE` to `1` instead of `1000`.
- Adds operation-completion waits around RubbleDB DBWrapper calls.
- Disables the original YCSB throttling path by calling `throttleNanos(0)`.
- Sets the default YCSB zero padding to `20`.
- Adds NoFDB-oriented evaluation scripts, username-aware output paths, remote result collection, and server CPU monitor collection.

The imported RocksDB/Rubble version changes deployment and RubbleDB runtime parameters:

- Uses the `CS0522` forks for setup instead of the original `lei-houjyu` repositories.
- Uses 64 MiB SST/memtable-oriented settings for RubbleDB config.
- Increases SST pool sizing and padding used by RubbleDB setup scripts.
- Adds server CPU monitor start/stop scripts and output collection into `/users/${username}/outputs`.
- Enables RocksDB WAL in the RubbleDB write path for NoFDB baseline durability.

### Harness Boundary

Some legacy scripts in this tree still contain old CloudLab hostnames, fixed `10.10.1.x` assumptions, `/mnt/data`, `/dev/nvme0n1`, or `/users/${username}` paths. They are preserved to document the tested source version, but the NoFDB superproject should parameterize deployment and execution through its `setup/` and `test/evaluation/` harness rather than directly depending on those hard-coded legacy paths.
