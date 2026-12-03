# modules/train_vm

The Spot training VM (`n2-highmem-16`, no external IP, IAP SSH, runs as the `training` account). It is created
**stopped**, and Terraform ignores its run state afterwards, so starting it for an experiment and stopping it after is
manual and an apply never interrupts a run. A Spot preemption stops it (the disk stays); start it again and resume.

The startup script (`envs/<env>/train_startup.sh.tftpl`) installs Python 3.14 and the helpers `firms-ua-train-install`
(a wheel with the `ml` extra) and `firms-ua` (CLI with the storage and `MLFLOW_TRACKING_URI` settings). Usage: see
`infra/README.md`.
