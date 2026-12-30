# 设备与角色

只写现状，不记怎么变成这样的。

## 清单

| 设备 | 配置 | 架构 | 角色 |
|---|---|---|---|
| MacBook Pro | M5，32GB，1TB | arm64 | 备用的开发机和操作端（2026-11-21 之前是主要的）；平时只用来远程连到 Mac mini |
| Ubuntu（3900X） | 12 核 24 线程，48GB，1TB，GTX 1660 | x86_64 | 集群宿主机：KVM 虚拟机跑 k3s |
| Mac mini | M4，16GB，256GB（`ssh mini`） | arm64 | 开发机；OrbStack 跑本地 compose；集群操作端；压测发起机（k6）；诊断 Agent 运行机 |
| DS218+ | 12TB | x86_64 | NFS、镜像仓库存储、MySQL 备份 |
| R2S | OpenWrt | — | 网关、DNS、DHCP、出网代理 |
| RT-AC5300 | — | — | 交换和 Wi-Fi 接入（口是千兆） |

为什么这样分：

- **集群放在 Ubuntu**：核心数最多，x86_64 镜像兼容性最好。用虚拟机而不是单机多容器节点，是为了能真实地关掉一个节点、切断节点间网络。
- **压测机与集群分离**：压测工具和被测系统抢资源会让数据失真。
- **开发和发压在同一台 Mac mini 上**（2026-11-21 起，主人定的：它一直开着、接有线，可以远程连上去，长时间的压测不用 MacBook 开着盖子陪跑）。代价是开发的负载会和 k6 抢 CPU，所以有一条规矩：**k6 在跑的时候，这台机器上不跑 `make test`、`make e2e`、`make images`、`make lint`；正式的一轮之前先 `make down`**（compose 空闲时也占约 4GB 内存）。长稳测试的几个小时里只做读文档、看监控、写记录这类事。
- **Mac mini 不加入集群**：混合架构要求每个镜像都多架构构建，和学习目标无关。
- **GTX 1660 不用于模型推理**：6GB 显存跑不了对诊断有用的模型，Agent 使用 Claude API。

## 开机需求

| 阶段 | 需要开机的设备 |
|---|---|
| 0、1 | 开发机 |
| 2 | 开发机、Ubuntu、NAS |
| 3 及以后 | Mac mini、Ubuntu、NAS、R2S（MacBook 不需要） |

## 开发机和操作端（Mac mini）

仓库在 `~/Workspace/oppenheimer`。下面这些在仓库之外，换一台机器要重新准备：

- **工具**：Homebrew 装 go、golangci-lint、helm、kubernetes-cli、mysql-client（要自己加进 `PATH`）、shellcheck、jq、gh、k6；`./bin` 用 `make tools` 生成。版本以 `docs/infra/versions.md` 为准。
- **OrbStack**：`~/.orbstack/config/docker.json` 的 `insecure-registries` 里要有集群的镜像仓库（`192.168.50.50:5000`，它是 HTTP 的），否则 `make images` 推不上去。内存上限留在默认的 8GB，剩下的给 k6。
- **ssh**：`~/.ssh/config` 里 `ubt` 指向宿主机，`nas` 指向 NAS；这台机器的公钥在宿主机和三台虚拟机的 `authorized_keys` 里。虚拟机的那一份是手工加的：`vm.sh create` 只写入发起那台机器的公钥，重建集群之后别的机器要重新加。
- **`mini` 这个别名在 Mac mini 上指向 `127.0.0.1`**。`scripts/cluster/k6.sh` 固定经 `ssh mini` 跑 k6，在哪台机器上发起都是同一条代码路径。
- **kubeconfig**：`scripts/cluster/k3s.sh kubeconfig` 取到 `~/.kube/oppenheimer.yaml`。
- **`gh`**：要 `gh auth login`。
- **`tmp/`** 不入库，历次压测、对账的原始数据在里面。

三个连不上局域网的坑，样子相似，原因不同：

- **Little Snitch**：新装或升级过的可执行文件第一次出站要主人在图形界面里放行。没放行时 Go 程序报 `connect: bad file descriptor`，kubectl 报 `read tcp ...: connection reset`，而 `curl` 是通的。用 Homebrew 升级 go、kubectl、helm、k6 之后，或者 `make build`、`make tools` 生成了新的二进制之后，先想到它。不要换一个已放行的程序去绕。
- **macOS 的本地网络权限**：按“谁启动的”算。会话放在 zellij 里、ssh 断开重连之后，里面的 kubectl、helm 报 `no route to host`，而 `curl`、`ping` 是通的。办法是在新的 ssh 会话里重开 zellij 和 Claude Code。换了终端程序也会这样，到“系统设置 → 隐私与安全性 → 本地网络”里看它有没有被允许。
- **经 ssh 的非交互命令不读 `~/.zshrc`**，`PATH` 里没有 Homebrew。远程执行 make 时用登录的交互 shell，或者先导出 `PATH`。

## 宿主机

三块网卡，R2S 上按 MAC 各绑定了一个地址：

| 网卡 | 接口名 | 地址 | 用途 |
|---|---|---|---|
| PCIe 有线 | `enp41s0` | 192.168.50.14 | 网桥 `br0` 的上联口，地址在网桥上；宿主机出网用它 |
| Wi-Fi | `wlp35s0` | 192.168.50.12 | 管理通道，`ssh ubt` 指向它（主人定的：有线不一定插着，Wi-Fi 总能连上） |
| 板载有线 | `enp39s0` | 192.168.50.13 | 兜底的管理通道，只有百兆 |

- `ubt` 只用来管宿主机（`on-host.sh`、`virsh`、关机，`bench.sh` 取宿主机的 CPU 计数）。集群的流量（`kubectl`、镜像仓库、入口、k6、NFS）都走有线的网桥，不经过 Wi-Fi；**宿主机的网线没插时，从 Wi-Fi 只能登录宿主机，节点和 MetalLB 的地址都到不了。** Wi-Fi 开着省电模式，延迟是几十毫秒、抖动大（有线是 0.5 毫秒），对 ssh 够用。
- 三条路互不依赖：网桥的上联断了，从 .13 和 .12 照样能登录（按源地址的策略路由，原理在 `scripts/cluster/host-setup.sh` 的注释里）。
- **网桥和板载口的地址是写死在宿主机上的静态地址，不是 DHCP 给的。** 主人在 R2S 上改了绑定之后，要改 `cluster.env` 的 `HOST_IP`、`HOST_FALLBACK_IP`、`HOST_WIFI_IP`，从 Wi-Fi 的地址连进去重跑 `host-setup.sh`，再改操作端 `~/.ssh/config` 里的 `ubt`；不改的话宿主机会占着已经绑给别的设备的地址（2026-12-29 改过一次，原来是 .7、.6、.8）。虚拟机在跑的时候可以做：网桥不重建，虚拟机的端口不掉。
- **PCIe 网卡的接口名跟着插槽走，不要换槽。** 换了之后有线和 Wi-Fi 都会改名，两条路同时断：这时从板载口登录，改宿主机 netplan 里的接口名和 `cluster.env` 的 `HOST_NIC`、`HOST_WIFI_NIC`，再重跑 `host-setup.sh`。
- 虚拟机磁盘在 `/var/lib/libvirt/images`（600G 的 LVM 卷）。三台虚拟机设了自启；宿主机关机时 `libvirt-guests` 先把它们正常关掉，最多等 300 秒。
- 没有修的两件小事：板载口没有链路（2026-12-29 再看：驱动和接口正常，开机以来没有协商成功过，是线或对端的口的问题；所以 .13 这条路没有实际验证过）；`logrotate.service` 是失败的（cloud-init 的日志在配置里重复定义）。

## 虚拟机

定义在 `scripts/cluster/cluster.env`，改规格用 `scripts/cluster/on-host.sh vm.sh resize <名字>`，一次一台。

| 虚拟机 | 地址 | vCPU | 内存 | 磁盘 | 角色 |
|---|---|---|---|---|---|
| k3s-server | 192.168.50.40 | 4 | 14GB | 100GB | 控制面，监控的后端（ADR-0030） |
| k3s-agent-1 | 192.168.50.41 | 8 | 15GB | 150GB | 工作节点（2026-12-02 多给 1GB，放 `mysql-main` 的从库，ADR-0057） |
| k3s-agent-2 | 192.168.50.42 | 8 | 14GB | 150GB | 工作节点 |

系统是 Ubuntu 26.04.1 的 cloud image，用户 `ubuntu`（免密 sudo，只能用 ssh 密钥登录）。磁盘是按需增长的 qcow2。vCPU 合计 20，没有超分；内存合计 43GB，宿主机留约 4GB，KVM 不预占。

## 内存预算（粗估）

三台虚拟机合计 43GB。这是装之前估的，实测的数在各设计文档里：

| 组件 | 预估 |
|---|---|
| K8s 系统组件 | 2GB |
| MySQL：2 分片 × 一主一从 | 4GB |
| Redis Cluster：6 节点 | 1.5GB |
| Kafka：3 broker | 4.5GB |
| Prometheus、Grafana、Alertmanager、Loki | 4GB（3a 实测：空闲时约 2 GB，压测时的峰值约 2.4 GB） |
| Tempo（单体模式） | 1GB（3a 实测：空闲 0.2 GB，不采样压测时峰值 1.55 GB，上限 2 GB） |
| OpenTelemetry Collector | 0.5GB（3a 实测：gateway 加三个 agent 空闲 0.4 GB，压测时 0.6 GB） |
| KEDA | 0.1GB（3a 实测） |
| Chaos Mesh | 0.5GB |
| 业务服务（多副本，含 CDC） | 3GB |
| 归档 MySQL 实例 | 1GB |
| 余量 | 约 20GB |

监控各组件实测的内存、磁盘和保留期见设计文档 3a 第 8 节“第 8 步的前一半”。

中间件实际的 requests 见设计文档 2b 的 6.1（比这里多一个 `mysql-main` 和 Sentinel）。

## 网络

局域网是 192.168.50.0/24，网关、DNS、DHCP 都在 R2S（192.168.50.2）。DHCP 池是 .100 到 .249；.1 到 .32 是 R2S 上给各设备的静态绑定，不要占用。集群的地址定义在 `scripts/cluster/cluster.env`：

| 地址 | 用途 |
|---|---|
| 192.168.50.2 | R2S |
| 192.168.50.3 | DS218+（`ssh nas`，端口 5022） |
| 192.168.50.12、.13、.14 | 宿主机的 Wi-Fi、板载口、网桥（见上） |
| 192.168.50.15、.16 | Mac mini 的 Wi-Fi、有线口（发压和给主人看页面用有线的 .16） |
| 192.168.50.40 到 .42 | k3s-server、k3s-agent-1、k3s-agent-2 |
| 192.168.50.43、.44 | 已在代理白名单里，留给以后加节点 |
| 192.168.50.50 到 .59 | MetalLB 地址池。.50 是镜像仓库（端口 5000），.51 是对外入口（Envoy Gateway，端口 80），其余未分配 |

- **虚拟机用桥接**：网卡接在宿主机的 `br0` 上，直接拿局域网地址。Wi-Fi 网卡不能接进网桥，所以集群要靠有线。
- **出网经 R2S 的代理**：代理（nikki）是 fake-ip 模式，带一份按 IP 和 MAC 的白名单。2026-12-29 看的时候这份名单是关着的，生效的是一条不限设备的规则，全网段都走代理。名单开着时，不在里面的设备解析域名拿到 198.18.0.0/16 的假地址，但连接不被代理接管：按域名的出网全都连不上，而 ping 真实 IP 是通的。名单里有宿主机三块网卡的 MAC、.14 和 .40 到 .44；MetalLB 的地址只接收进来的访问，不需要进名单。
- **`.svc` 结尾的名字不答假地址**（2026-12-03 主人在 nikki 上加的：`fake-ip-filter` 里的 `+.svc`，加 `nameserver-policy` 让它答“不存在”）。没有它的时候，集群里不带 `.cluster.local` 的 Pod 名字在 Pod 重启期间会漏到这里、解析成假地址并被缓存（阶段 4 的 V4）。重装路由器或换代理时要记得带上这一条。别的不存在的外部域名仍然会得到假地址。
- **节点不接受 IPv6 的路由通告**（`accept-ra: false`）：通告里带的 IPv6 DNS 不经过代理，返回被污染的地址（设计文档 2a 第 11 节）。集群只用 IPv4。
- **NAS 的 NFS**：共享文件夹 `k8s`（`/volume1/k8s`），只对 192.168.50.40/29 开放，Squash 是“无映射”。子目录由 `scripts/cluster/addons.sh nfs` 建，要直接挂子目录。
- **有线是千兆**：网卡最高 5G，但路由器的口只有千兆。实测从节点读 NAS 是 113 MB/s。
