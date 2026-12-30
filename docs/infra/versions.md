# 组件版本

## 选型规则

1. 优先选最新的 **LTS** 版本。
2. 组件没有 LTS 概念时，选最新的**正式稳定版**（GA）。
3. 不用 RC、beta、nightly。
4. 版本号在引入组件时去官方发布页查证，不凭记忆填写。
5. 镜像和依赖固定到具体版本，不用 `latest` 标签。
6. 需要偏离规则时（例如某个 Operator 还不支持最新版），在备注里写明原因。

## 版本表

引入一个组件时在这里登记一行，升级时更新。

| 组件 | 版本 | 类型（LTS / 稳定版） | 查证日期 | 备注 |
|---|---|---|---|---|
| Go | 1.27 | 稳定版 | 2026-11-11 | 本机已装 1.27.3；Go 没有 LTS，只支持最近两个大版本 |
| actions/checkout | v7 | 稳定版 | 2026-11-11 | CI |
| actions/setup-go | v7 | 稳定版 | 2026-11-11 | CI |
| actions/cache | v6（查证时最新 v6.1.0） | 稳定版 | 2026-12-30 | CI，每个 job 自己的 Go 构建缓存（`.github/actions/setup-go`），只有推到 main 时写 |
| actions/upload-artifact | v7 | 稳定版 | 2026-11-11 | CI，端到端测试失败时上传服务日志 |
| codecov/codecov-action | v7（查证时最新 v7.1.1） | 稳定版 | 2026-11-19 | CI，按模块上传测试覆盖率 |
| golangci-lint-action | v9 | 稳定版 | 2026-11-11 | CI |
| golangci-lint | v2.15 | 稳定版 | 2026-11-11 | CI 与本地保持一致 |
| k8s.io/client-go | v0.37.2 | 稳定版 | 2026-11-24 | 连同 `k8s.io/api`、`k8s.io/apimachinery` 同版本，对应集群的 Kubernetes 1.37。诊断 Agent 的 `kube_*` 工具用（只读，设计文档 3d 的 3.3）。版本是从 Go 模块代理查的。只有 `services/agent` 依赖它 |
| anthropic-sdk-go | v2.13.0 | 稳定版 | 2026-11-24 | `github.com/anthropics/anthropic-sdk-go/v2`，诊断 Agent 调 Claude API（设计文档 3d、ADR-0038）。版本是从 Go 模块代理查的（v2 的最新版；v1 仍在发，最新 v1.84.0），没有 LTS。走 beta 命名空间（`client.Beta.Messages`），因为服务端的拒绝回退只在那里有。模型的价格表写在 `services/agent/internal/llm/price.go`，查证日期同 |
| modelcontextprotocol/go-sdk | v1.9.1 | 稳定版 | 2026-12-19 | `github.com/modelcontextprotocol/go-sdk`，官方的 MCP Go SDK，诊断 Agent 把只读工具开放给 MCP 客户端用（设计文档 6c、ADR-0065）。版本是从 Go 模块代理查的（2026-12-07 发布），没有 LTS。支持的协议版本到 2026-07-28。只有 `services/agent` 依赖它 |
| DeepSeek API | 模型 `deepseek-v4-pro`、`deepseek-flash` | 托管服务 | 2026-11-24 | 诊断 Agent 的另一个模型后端（设计文档 3d 第 9 节、ADR-0040）。没有用 SDK：OpenAI 兼容协议的客户端是手写的（`services/agent/internal/llm/openai.go`），没有新增依赖。模型名、价格、协议上的细节是从 `api-docs.deepseek.com` 查的；价格表在 `services/agent/internal/llm/price.go`（填的是高峰时段的价）。OpenAI 的预设没有固定模型，要用 `-model` 和 `-price` 给。**`deepseek-flash` 是会变的别名，没法固定版本**：2026-10-17 起是 V4.1-Flash-1017，2026-12-14 起是 V4.1-Flash-1214（R1 用的是前者，R2 用的是后者；出处是官方更新日志） |
| promtool | 3.13.5 | LTS | 2026-11-22 | 随 Prometheus 的发布包（`prometheus-3.13.5.<os>-<arch>.tar.gz`，来源 github.com/prometheus/prometheus/releases，只取 `promtool`），版本跟集群上的 Prometheus（`cluster.env` 的 `PROMETHEUS_VERSION`，3.13 是 LTS）。`make promtool` 装进 `./bin` 并校验发布页 `sha256sums.txt`；SLO 规则的单元测试和下发前的检查用，版本写在 `Makefile` 里，升级时和 `cluster.env` 一起改 |
| amtool | 0.35.0 | 稳定版 | 2026-11-23 | 随 Alertmanager 的发布包（`alertmanager-0.35.0.<os>-<arch>.tar.gz`，来源 github.com/prometheus/alertmanager/releases，只取 `amtool`），版本跟集群上的 Alertmanager（kube-prometheus-stack 的 chart 带的，`kubectl -n monitoring get alertmanager` 看得到 v0.35.0）。`make amtool` 装进 `./bin` 并校验发布页 `sha256sums.txt`；检查 Alertmanager 的配置和核对路由用（`make alertmanager-test`），版本写在 `Makefile` 里，chart 升级时一起看；Alertmanager 没有 LTS |
| yq | v4.54.3 | 稳定版 | 2026-11-22 | mikefarah/yq，来源 github.com/mikefarah/yq/releases（`yq_<os>_<arch>`，校验发布页 `checksums` 里的 SHA-256）。从 `PrometheusRule` 清单里抽 `.spec.groups` 给 promtool；`make yq` 装进 `./bin`。ubuntu-latest 预装了同版本，但本机没有，两边统一用 `./bin` 里的；没有 LTS |
| MySQL | 9.7.4 | LTS | 2026-11-11 | 集群上也是这个版本，server-id：`mysql-order-0` 11、12，`mysql-order-1` 21、22，`mysql-main` 1（和本机 compose 对应）。Docker Hub 的 `lts` 标签指向 9.7 系列；`latest` 是创新版 26.10，不用 |
| Envoy | v1.40.2 | 稳定版 | 2026-11-14 | 服务之间的熔断和并发隔离（ADR-0020）。镜像 `envoyproxy/envoy:v1.40.2`。没有 LTS，同时维护最近四个小版本 |
| Redis | 8.10.3 | 稳定版 | 2026-11-11 | compose 里有四个实例，同一个镜像：`redis`（闸门和锁，`noeviction`，AOF）、`redis-cache`（查询缓存和 gateway 的限流状态，`allkeys-lru`，不持久化；限流的桶丢了只是重新装满）和 `redis-geo`（location 的骑手位置索引，`noeviction`，不持久化，宿主机端口 6381；2026-11-30 加的；集群上也有，`deploy/cluster/redis/redis-geo.yaml`）和 `redis-risk`（risk 的滑动窗口计数，`noeviction`，不落盘，宿主机端口 6382；集群上也有，`deploy/cluster/redis/redis-risk.yaml`，maxmemory 256mb），升级时一起改（集群上的两个清单里的镜像 tag 也是同一个） |
| Kafka | 4.4.0 | 稳定版 | 2026-11-11 | `apache/kafka` 镜像，KRaft 模式 |
| buf | v1.75.0 | 稳定版 | 2026-11-11 | 版本写在 `Makefile` 和 CI 里，升级时一起改 |
| protoc-gen-go | v1.36.12 | 稳定版 | 2026-11-11 | 同上 |
| protoc-gen-go-grpc | v1.6.2 | 稳定版 | 2026-11-11 | 同上 |
| bufbuild/buf-action | v1 | 稳定版 | 2026-11-11 | CI |
| google.golang.org/grpc | v1.85.0 | 稳定版 | 2026-11-11 | |
| go-sql-driver/mysql | v1.10.1 | 稳定版 | 2026-11-11 | |
| pressly/goose | v3.30.0 | 稳定版 | 2026-11-11 | 数据库迁移，作为库嵌入各服务 |
| gin | v1.12.0 | 稳定版 | 2026-11-11 | 仅 gateway 使用 |
| oapi-codegen | v2.8.2 | 稳定版 | 2026-11-11 | 由 OpenAPI 规范生成 gateway 的类型和服务端接口；版本写在 `Makefile` 里，CI 通过 `make openapi-tools` 安装同一版本 |
| twmb/franz-go | v1.22.3 | 稳定版 | 2026-11-11 | Kafka 客户端，见 ADR-0007；管理接口 `pkg/kadm` v1.20.0 |
| redis/go-redis | v9.23.0 | 稳定版 | 2026-11-11 | Redis 客户端，见 ADR-0007 |
| uber/h3-go | v4.6.0 | 稳定版 | 2026-11-30 | 导入路径 `github.com/uber/h3-go/v4`，`go.mod` 要求 Go 1.24。只有 location 用：门店表的 `h3_cell` 列和 H3 的对比实现（ADR-0046）。发布页的最新版（2026-11-19）；从这一版起主包是纯 Go 的，不要 cgo，在 `CGO_ENABLED=0` 下编译过 |
| mmcloughlin/geohash | v0.10.0 | 稳定版 | 2026-11-30 | 只在 location 的测试里用，对拍自己写的 GeoHash（`services/location/internal/geo`）。最新版发布于 2020-04-03，之后没有更新，所以不放进生产代码 |
| PostgreSQL | 19.0 | 稳定版 | 2026-11-30 | 官方 2026-11-19 发布的正式版（Postgres 没有 LTS，每个大版本支持五年）。采用时发布 11 天，现在只在本机和 CI 用；上集群时再看一次要不要等 19.1。检索和 location 的 PostGIS 对比实现用（ADR-0063、设计文档 6b 检索）。镜像是自己构建的：`deploy/compose/postgres/Dockerfile`，官方镜像 `postgres:19.0` 加下面两个扩展 |
| pgvector | 0.8.7 | 稳定版 | 2026-11-30 | PGDG 的 apt 源里 `postgresql-19-pgvector` 的候选版本（在 `postgres:19.0` 镜像里 `apt-cache policy` 查的，`0.8.7-2.pgdg13+1`）。PGDG 的源只留最新的包，上游出新版本后 Dockerfile 会构建失败，要改版本号 |
| PostGIS | 3.7.0 | 稳定版 | 2026-11-30 | 官方 2026-10-30 发布，支持 Postgres 14 到 19。apt 包 `postgresql-19-postgis-3`（`3.7.0+dfsg-2.pgdg13+1`）。只给 location 的对比实现用 |
| jackc/pgx | v5.13.0 | 稳定版 | 2026-11-30 | Postgres 的 Go 驱动，版本是从 Go 模块代理查的。`services/location`（只有 PostGIS 的对比实现）和 `retrieval` 用 |
| pgvector/pgvector-go | v0.4.1 | 稳定版 | 2026-11-30 | pgvector 的 Go 类型，版本是从 Go 模块代理查的。只有 `retrieval` 用。`retrieval` 另外用到的 `pressly/goose` 和 `go.yaml.in/yaml/v3` 和别的模块同版本 |
| go-mysql-org/go-mysql | v1.16.0 | 稳定版 | 2026-11-13 | CDC 服务读 binlog 用它的 `replication` 包（ADR-0014）。GitHub 的 API 当时访问不了，版本是从仓库的标签列表和 Go 模块代理核对的；已实测能从 MySQL 9.7.4 读到列名、行映像和提交时间 |
| kafbat-ui | v1.5.0 | 稳定版 | 2026-11-14 | Kafka 的 Web 界面，镜像 `ghcr.io/kafbat/kafka-ui:v1.5.0`（tag 带 `v`），GitHub releases 上的最新正式版，发布于 2026-04-20。仅本机开发用，profile `ui`，只读，宿主机端口 8090（`KAFKA_UI_PORT`），见下 |
| grafana/otel-lgtm | 0.41.0 | 稳定版 | 2026-11-14 | 本机可观测后端，一个容器里有 OpenTelemetry Collector、Tempo、Prometheus、Loki、Grafana。Docker Hub 的最新正式 tag（2026-11-13 发布，有 amd64 和 arm64）。版本号是 0.x，没有 LTS。仅本机开发用，profile `obs`，宿主机端口 4317（OTLP gRPC）、4318（OTLP HTTP）、3000（Grafana，`GRAFANA_PORT`），数据不持久化，见 ADR-0023 |
| Temporal 开发版 server（CLI） | 1.11.0 | 稳定版 | 2026-12-22 | 镜像 `temporalio/temporal:1.11.0`，是 Temporal CLI 的镜像，用它自带的单进程 server（`temporal server start-dev`；`--version` 报的是 Server 1.33.0、UI 2.61.0）。CLI 的 GitHub releases 上的最新正式版（2026-12-17 发布），有 amd64 和 arm64，没有 LTS。**只给 `experiments/remediation` 的对比实验用**（设计文档 6c 处置审批、ADR-0081），业务服务不依赖它，不上集群。profile `temporal`，宿主机端口 7233（gRPC，`TEMPORAL_PORT`）、8233（Web UI），存储是进程内的 SQLite，不持久化 |
| go.temporal.io/sdk | v1.53.0 | 稳定版 | 2026-12-22 | Temporal 的 Go SDK，连同它要的 `go.temporal.io/api` v1.64.4。GitHub releases 上的最新正式版（2026-12-08 发布），版本也从 Go 模块代理核对过，没有 LTS。只有 `experiments/remediation` 依赖它，不进任何服务的 `go.mod` |
| go.opentelemetry.io/otel | v1.47.0 | 稳定版 | 2026-11-14 | 链路和指标。同版本还有 `sdk`、`sdk/metric`、`trace`、`exporters/otlp/otlptrace/otlptracegrpc`、`exporters/otlp/otlpmetric/otlpmetricgrpc`（OTLP gRPC 导出器），版本一起升。装配在 `pkg/otelx`，见 ADR-0004、ADR-0023 |
| otel contrib：otelgrpc | v0.72.0 | 稳定版 | 2026-11-14 | `go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc`，gRPC 的链路传播和指标 |
| otel contrib：runtime | v0.72.0 | 稳定版 | 2026-11-14 | `go.opentelemetry.io/contrib/instrumentation/runtime`，Go 运行时指标（GC、goroutine 等） |
| redis/go-redis/extra/redisotel | v9.23.0 | 稳定版 | 2026-11-14 | `github.com/redis/go-redis/extra/redisotel/v9`，Redis 调用的链路和指标，版本与 go-redis 一致 |
| XSAM/otelsql | v0.44.0 | 稳定版 | 2026-11-14 | `github.com/XSAM/otelsql`，`database/sql` 的链路和指标（MySQL） |
| Ubuntu（集群节点） | 26.04.1 LTS | LTS | 2026-11-15 | cloud image `ubuntu-26.04-server-cloudimg-amd64.img`，内核 7.0；宿主机也是 26.04 |
| k3s | v1.37.2+k3s1 | 稳定版 | 2026-11-15 | 稳定通道当天的版本（`update.k3s.io`）；版本写在 `scripts/cluster/cluster.env`，不走通道。自带 containerd 2.3.7、Gateway API 的 CRD v1.6.3（标准通道） |
| MetalLB | v0.16.2 | 稳定版 | 2026-11-15 | Helm chart 0.16.2，只用二层模式，`frrk8s.enabled=false`（ADR-0025） |
| Envoy Gateway | v1.10.0 | 稳定版 | 2026-11-15 | chart `oci://docker.io/envoyproxy/gateway-helm`。兼容性表：Envoy v1.40.x、Gateway API v1.6.1、Kubernetes v1.34 到 v1.37，支持到 2027-05-05。实际用的 Gateway API CRD 是 k3s 自带的 v1.6.3（设计文档 2a 第 11 节） |
| Strimzi | 1.3.1 | 稳定版 | 2026-11-15 | Kafka 的 Operator，chart `oci://quay.io/strimzi-helm/strimzi-kafka-operator`。支持 Kafka 4.2.0 到 4.3.2、Kubernetes 1.32 到 1.37 |
| Istio | 1.32.0 | 稳定版 | 2026-11-15 | 服务网格（设计文档 2d）；2026-11-09 发布，没有 LTS，支持到约 2027-06，支持 Kubernetes 1.33 到 1.37，Envoy 分支 v1.40。chart（`base`、`istiod`）和 istioctl 取自 GitHub 发布包（官方 Helm 仓库当天还没有 1.31 以后的版本），镜像 `docker.io/istio/pilot:1.32.0`、`docker.io/istio/proxyv2:1.32.0` |
| kube-prometheus-stack（chart） | 93.3.1 | 稳定版 | 2026-11-17 | 可观测（设计文档 3a、ADR-0030），命名空间 `monitoring`，release 名 `kps`。chart 默认带 prometheus-operator v0.95.2、Grafana 13.3.1、Alertmanager v0.35.0、node-exporter v1.12.1、kube-state-metrics v2.20.0（都是渲染 chart 看到的镜像 tag），这几样用默认的。没有 LTS |
| Prometheus | v3.13.5 | LTS | 2026-11-17 | 3.13 是当前的 LTS（支持到 2027-07-31）；chart 默认的是 v3.16.0，在 values 里换掉（`cluster.env` 的 `PROMETHEUS_VERSION`，镜像 tag `v3.13.5-distroless`）。补丁号是从 quay.io 的 tag 列表查的；打开了 OTLP 接收端和 exemplar 存储 |
| Grafana Loki | 3.7.10 | 稳定版 | 2026-11-17 | 日志（设计文档 3a）。GitHub releases 的最新正式版（4.0 只有 rc），没有 LTS。chart 是 `grafana-community/loki` 21.3.1（仓库 `https://grafana-community.github.io/helm-charts`），单体模式、文件系统存储 |
| Grafana Tempo | 3.1.1 | 稳定版 | 2026-11-17 | 链路（ADR-0024）。GitHub releases 的最新正式版，没有 LTS。chart 是 `grafana-community/tempo` 3.2.1（单体模式；旧仓库 `grafana/helm-charts` 里的 `tempo`、`tempo-distributed` 已标弃用）。3.x 的单体模式不需要 Kafka |
| OpenTelemetry Collector contrib | 0.165.0 | 稳定版 | 2026-11-17 | 链路、指标、日志的汇聚和转发（设计文档 3a），命名空间 `monitoring`，两个 release：`otel-gateway`（Deployment）和 `otel-agent`（DaemonSet，读容器日志）。GitHub releases 的最新正式版，没有 LTS；镜像 `otel/opentelemetry-collector-contrib:0.165.0`（要 contrib 的 transform、filelog、otlphttp）。chart 是 `open-telemetry/opentelemetry-collector` 0.178.3（仓库 `https://open-telemetry.github.io/opentelemetry-helm-charts`），默认的应用版本是 0.163.2，用 `--set image.tag` 覆盖 |
| mysqld_exporter | v0.21.0 | 稳定版 | 2026-11-17 | MySQL 的指标（设计文档 3a、ADR-0030 第 8 项），命名空间 `monitoring`，多目标模式。GitHub releases 的最新正式版（2026-10-22），没有 LTS；镜像 `quay.io/prometheus/mysqld-exporter:v0.21.0`。在 MySQL 9.7.4 上实测：`SHOW REPLICA STATUS` 能用（它依次试 `SHOW ALL SLAVES STATUS`、`SHOW SLAVE STATUS`、`SHOW REPLICA STATUS`），指标名仍带 `slave_status`，但 9.x 的字段名是新的（`seconds_behind_source`、`replica_io_running`） |
| redis_exporter | v1.97.0 | 稳定版 | 2026-11-17 | Redis 的指标（同上），命名空间 `monitoring`，多目标模式。GitHub releases 的最新正式版（2026-11-04），没有 LTS；镜像 `oliver006/redis_exporter:v1.97.0-alpine`（Docker Hub 的 tag 带 `v`） |
| KEDA | 2.21.1 | 稳定版 | 2026-11-17 | 按 Prometheus 里的请求速率伸缩 gateway、order（设计文档 3a 的 3.8、ADR-0030 第 10 项），命名空间 `keda`，release 名 `keda`。GitHub releases 的最新正式版（2026-11-15），没有 LTS；chart `kedacore/keda` 2.21.1（仓库 `https://kedacore.github.io/charts`），chart 和应用同一个版本号，镜像在 `ghcr.io/kedacore/`。官方测试的 Kubernetes 是 1.34 到 1.36；在我们的 1.37.2 上实测：三个组件就绪，`external.metrics.k8s.io` 可用，`prometheus` 和 `cpu` 两种触发器扩缩正常 |
| Chaos Mesh | 2.8.8 | 稳定版 | 2026-11-24 | 故障注入（设计文档 4a 的 3.2、ADR-0041），命名空间 `chaos-mesh`，release 名 `chaos-mesh`。chart 仓库 `https://charts.chaos-mesh.org` 的最新版（2026-11-24 查），没有 LTS；chart 和应用同一个版本号。不装 dashboard，controller-manager 1 个副本，`chaosDaemon.runtime=containerd`、套接字 `/run/k3s/containerd/containerd.sock`。在 k3s v1.37.2、containerd 2.3.7、内核 7.0.0 上实测：PodChaos、NetworkChaos、StressChaos、IOChaos、TimeChaos、DNSChaos 六类都生效并到时恢复（`make chaos-smoke`） |
| Kafka（集群上） | 4.3.2 | 稳定版 | 2026-11-15 | **偏离规则**：最新的是 4.4.0（本机 compose 在用），Strimzi 还不支持。Strimzi 支持后升级 |
| distribution（registry） | 3.1.2 | 稳定版 | 2026-11-15 | 集群里的镜像仓库，镜像 `registry:3.1.2`，数据在 NAS |
| podinfo | 6.9.0 | 稳定版 | 2026-11-15 | 只在 `make cluster-smoke` 里临时部署，回显请求头 |
| kubectl / helm（MacBook） | v1.37.2 / v4.3.2 | 稳定版 | 2026-11-15 | Homebrew 安装 |
| oapi-codegen/runtime | v1.9.0 | 稳定版 | 2026-11-11 | 生成代码的运行时依赖（参数绑定），仅 gateway 使用 |
| k6 | 2.4.0 | 稳定版 | 2026-11-12 | 发布日期 2026-11-12；没有 LTS，用最新正式版。本机用镜像 `grafana/k6:2.4.0`（`scripts/k6-local.sh`），发压机 Mac mini 上是 Homebrew 的 k6 2.4.0（`scripts/cluster/k6.sh`） |
| golang（构建镜像） | 1.27.4 | 稳定版 | 2026-11-15 | 服务镜像的构建阶段，Docker Hub 官方镜像 `golang`，1.27 系列最新补丁版本；https://hub.docker.com/_/golang 。吞吐对比里 1a（732f9ab）的镜像（`deploy/docker/bench1a.Dockerfile`）也用它编译，两边的编译器和运行时相同 |
| distroless static（运行镜像） | static-debian13:nonroot@sha256:aafe9936…e3931 | 无版本号，按摘要固定 | 2026-11-15 | 基于 Debian 13（trixie），多架构清单的摘要；`gcr.io/distroless/static-debian13`，见 https://github.com/GoogleContainerTools/distroless 。1a 的镜像（`deploy/docker/bench1a.Dockerfile`）用同一个摘要 |
| distroless base（端到端测试的运行镜像） | base-debian13:nonroot@sha256:a08d9054…b0c5db | 无版本号，按摘要固定 | 2026-11-15 | `deploy/docker/e2e.Dockerfile`。带 `-race` 的测试二进制要 cgo、动态链接 glibc，static 镜像起不来，换成多了 glibc 的 base（仍然没有 shell）。摘要是 `gcr.io/distroless/base-debian13:nonroot` 当天的多架构清单（`docker buildx imagetools inspect` 从官方仓库读出），glibc 2.41（Debian 13），和构建阶段一致 |
| distroless static debug（删 Pod 对账测试的运行镜像） | static-debian13:debug-nonroot@sha256:7df9fac2…854a0c | 无版本号，按摘要固定 | 2026-11-15 | `deploy/docker/chaos.Dockerfile`（load、recon）。测试 Pod 要一个 shell 来分阶段运行命令，debug 变体是 static 加 busybox（`/busybox` 下的 sh、sleep、cat、setsid、nohup、wget），仍然没有包管理器。摘要是 `gcr.io/distroless/static-debian13:debug-nonroot` 当天的多架构清单（`docker buildx imagetools inspect` 从官方仓库读出），同一天 `static-debian13:nonroot` 的摘要和上面登记的一致 |
| gcc-x86-64-linux-gnu（交叉编译器） | 随 Debian 13 的源 | 不单独固定 | 2026-11-15 | `deploy/docker/e2e.Dockerfile` 的构建阶段在 arm64 的 MacBook 上 `apt-get install gcc-x86-64-linux-gnu libc6-dev-amd64-cross`，给 `-race` 交叉编译 amd64 的 cgo。版本跟着 `golang:1.27.4` 这个镜像的 Debian 13 源走（实测 glibc 2.41-12+deb13u4），只用于编译、不进运行镜像 |
| Leaflet | 1.9.4 | 稳定版 | 2026-12-25 | 运维看的骑手地图用的地图库（ADR-0085）。npm 的 `latest` 是 1.9.4，2.0 还在 beta（`2.0.0-beta.6`，2026-12-03）。从 npm 的发布包里取 `dist/leaflet.js`、`dist/leaflet.css` 和 `LICENSE`（BSD-2-Clause），放在 `services/location/internal/leaflet/`，随二进制内嵌，不引 CDN。发布包 `leaflet-1.9.4.tgz` 的 sha512 和 registry 登记的 `dist.integrity` 对过；`leaflet.js` 的 sha256 是 `db49d009c841f5ca34a888c96511ae936fd9f5533e90d8b2c4d57596f4e5641a`，`leaflet.css` 是 `a7837102824184820dfa198d1ebcd109ff6d0ff9a2672a074b9a1b4d147d04c6`。没有带 `dist/images/`（默认的图钉和图层控件用的，页面没有用到）。底图的瓦片不是依赖：默认是 OpenStreetMap 官方的 `tile.openstreetmap.org`，由浏览器去取，地址可配 |

## 本机 compose 的 MySQL 实例（2026-11-13）

镜像都是上表的 MySQL 版本。order 的 4 个实例调小了内存（关 `performance_schema`、缓冲池 64 MB 等，见 compose 文件里的注释），空闲时主库约 140 MiB、从库约 180 MiB。

| compose 服务 | 用途 | 宿主机端口 | server-id |
|---|---|---|---|
| `mysql` | inventory、payment、`order_archive_db`（订单冷库，ADR-0016），chaos 和 bench 的库 | 3306 | 1 |
| `mysql-test` | `make test` 的临时库（2026-12-21 起）。数据目录在内存盘上，容器停了就没有；参数和 `mysql` 一样 | 3307 | 9 |
| `mysql-order-0` | `order_db_0` 主库 | 3311 | 11 |
| `mysql-order-0-replica` | `order_db_0` 从库 | 3312 | 12 |
| `mysql-order-1` | `order_db_1` 主库 | 3321 | 21 |
| `mysql-order-1-replica` | `order_db_1` 从库 | 3322 | 22 |
| `mysql-order-2` | 扩容演练（profile `expand`）：`order_db_2` 主库，由 `mysql-order-0` CLONE 而来 | 3331 | 31 |
| `mysql-order-2-replica` | `order_db_2` 从库 | 3332 | 32 |
| `mysql-order-3` | 扩容演练（profile `expand`）：`order_db_3` 主库，由 `mysql-order-1` CLONE 而来 | 3341 | 41 |
| `mysql-order-3-replica` | `order_db_3` 从库 | 3342 | 42 |

后四个实例属于 compose 的 `expand` profile，平时 `make up` 不启动；`make expand-up` 启动，`make expand-down` 连同数据卷删除，复制和提升由 `scripts/expand.sh` 完成（设计文档 1c 的 5.7）。镜像和参数与其他 order 实例一致，只多了 `restart: unless-stopped`：CLONE 完成后 mysqld 会退出，官方镜像里没有守护进程，靠容器的重启策略拉起。CLONE 插件在官方镜像里可用（`INSTALL PLUGIN clone SONAME 'mysql_clone.so'`，实测 9.7.4）。

复制由 `scripts/mysql-replication.sh` 建立（`make up` 会调用，可重复运行）。从库用 `--relay-log=relay-bin` 固定了中继日志的文件名（默认取主机名，容器重建后会找不到旧文件）；复制元数据损坏时脚本会按从库的 `gtid_executed` 重新配置。

五个实例都开了 `binlog_row_metadata=FULL`，binlog 里带列名，CDC 靠它得到列名。

CDC 伪装成从库读 binlog，要占用 server-id，不能和上表以及彼此重复：

| 流水线 | 源（默认） | server-id |
|---|---|---|
| `order-0` | `mysql-order-0-replica` | 1011 |
| `order-1` | `mysql-order-1-replica` | 1021 |
| `order-2` | `mysql-order-2-replica`（扩容后） | 1031 |
| `order-3` | `mysql-order-3-replica`（扩容后） | 1041 |
| `order-0`（集群上的 e2e 那一套） | `mysql-order-0-1`（和长期运行的那一套同一个从库） | 1012 |
| `order-1`（集群上的 e2e 那一套） | `mysql-order-1-1`（同上） | 1022 |

集群上 `oppenheimer-e2e` 命名空间里的 cdc（`deploy/cluster/services/e2e/cdc.yaml`）和长期运行的 cdc 读同一个从库，server-id 必须不同：同一个 server-id 的第二个 binlog 连接会把第一个踢掉。本机的 `make e2e` 连的是本机的 MySQL，仍用 1011、1021。

CDC 的集成测试每个用例用一个 10 万以上的随机 server-id，避免并行的用例互相踢掉连接。

CDC 的 MySQL 账号 `cdc` 由复制脚本在两个主库上创建（从库只读，账号靠复制到达）。

## 本机 compose 的 kafbat-ui（2026-11-14）

属于 compose 的 `ui` profile，平时 `make up` 和 CI 不启动；`make kafka-ui` 启动并打印地址，`make kafka-ui-down` 删除，`make down` 也会带上它。

| compose 服务 | 用途 | 宿主机端口 | 备注 |
|---|---|---|---|
| `kafka-ui` | 看 topic、消息、消费组 lag | 8090（只绑 127.0.0.1） | 连 `kafka:19092`；`KAFKA_CLUSTERS_0_READONLY=true` 只读；不设登录；堆上限 256 MB，容器上限 512 MB；未配置 protobuf serde |

## 本机 compose 的 Envoy 边车（2026-11-14）

每个服务一个边车（ADR-0020，配置在 `deploy/envoy/<服务>.yaml`），`make up` 启动，镜像 `envoyproxy/envoy:v1.40.2`。服务是宿主机上的进程，调用下游时连自己边车的出站端口；入站端口 15001 只在边车之间用（容器网络内），不发布到宿主机。`scripts/lib/sidecar.sh` 里是脚本用的同一份端口。

| compose 服务 | 管理端口（宿主机，`/stats`、`/ready`） | 出站端口（宿主机） | 备注 |
|---|---|---|---|
| `envoy-gateway` | 19901 | 15081 order、15082 inventory、15083 payment、15084 orderindex、15085 location（10b；location 本机没有自己的边车，直连 9087） | gateway 没有入站边车，客户端直接访问 8080 |
| `envoy-order` | 19902 | 15182 inventory | 入站 15001 转给 order 的 gRPC 9081 |
| `envoy-payment` | 19903 | 15281 order | 入站 15001 转给 payment 的 gRPC 9083 |
| `envoy-inventory` | 19904 | 无 | 入站 15001 转给 inventory 的 gRPC 9082 |
| `envoy-orderindex` | 19905 | 无 | 入站 15001 转给 orderindex 的 gRPC 9084 |

统计项例子：`curl -s 127.0.0.1:19901/stats | grep to_inventory`。并发上限溢出看 `cluster.to_<下游>.upstream_rq_active_overflow`（HTTP/2 的在途请求上限），熔断看 `cluster.to_<下游>.outlier_detection.ejections_enforced_total` 和 `ejections_active`。

## 待引入（引入时查证并移到上表）

| 组件 | 阶段 | 是否有 LTS |
|---|---|---|
| Strimzi、MySQL Operator | 2 | 无 |
| OpenTelemetry Collector 与 Go SDK | 1d / 3 | 无 |
| Grafana、Loki、Alertmanager | 3 | 无 |
| Rust | 11 | 无，选最新 stable |

「是否有 LTS」一栏是初步判断，引入时一并核实。
