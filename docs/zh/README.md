# open-ledger 文档

> Language: **中文** | [English](../en/README.md)

语言选择：[../README.md](../README.md)。仓库总览：[../../README-zh.md](../../README-zh.md)。  
默认入口是英文 [`../en/`](../en/README.md)；本目录是同路径中文镜像。

| 文档 | 内容 |
|---|---|
| [architecture.md](./architecture.md) | 边界、仓库地图、不变量 |
| [design.md](./design.md) | E/Qw/Qa、Bookie API、recover、AR |
| [async-threading.md](./async-threading.md) | Callback gRPC + 写/等/读 WorkPool |
| [write-path.md](./write-path.md) | 写入控制流（prepare → journal force → finish） |
| [finish-mutation.md](./finish-mutation.md) | `finish_mutation` 步骤、触及的数据、是否阻塞 flush |
| [journal-force-state.md](./journal-force-state.md) | `JournalForceState` 合批控制面 |
| [development.md](./development.md) | 开发规范与测试分层 |
| [deploy/local-k8s.md](./deploy/local-k8s.md) | 构建镜像、导入 k3s、部署 |
| [deploy/failure-tests.md](./deploy/failure-tests.md) | 故障矩阵与通过标准 |
| [deploy/test-taxonomy.md](./deploy/test-taxonomy.md) | 验证分类 |
