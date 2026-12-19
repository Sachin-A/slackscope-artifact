# SlackScope

Artifact for SlackScope (NSDI '27). It contains the evaluation: the test application, cluster setup, experiment harness,
and the scripts behind the paper's figures and tables.

## Requirements

- 11 machines or VMs with Ubuntu 22.04 and 4 vCPUs each: one control-plane node with 8 GiB of RAM and 10 workers with
  4 GiB each.
- Kubernetes 1.30 and Istio 1.27 in ambient mode; `setup/` installs them.
- A deploy machine with Docker and kubectl access to the cluster.
- Python 3.8–3.11 with the packages in `requirements.txt`.

## Data

Section 5.1 uses the Alibaba cluster-trace-microservices-v2021 (MSCallGraph) from the Alibaba Cluster Trace Program
(https://github.com/alibaba/clusterdata). The traces are not redistributed here; their use is subject to the program's
terms. Please cite:

```bibtex
@inproceedings{luo2021characterizing,
  title={Characterizing Microservice Dependency and Performance: Alibaba Trace Analysis},
  author={Luo, Shutian and Xu, Huanle and Lu, Chengzhi and Ye, Kejiang and Xu, Guoyao and Zhang, Liping and Ding, Yu and He, Jian and Xu, Chengzhong},
  booktitle={Proceedings of the ACM Symposium on Cloud Computing},
  pages={412--426},
  year={2021}
}
```

## License

Apache License 2.0 (`LICENSE`).
