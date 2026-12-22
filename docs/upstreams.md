# 上游来源与提交审查

## 上游约定

| remote | 仓库 | 代码分支 | 推送约定 |
| --- | --- | --- | --- |
| `origin` | 当前项目的远程仓库 | `Alpha` | 本项目的正常推送目标 |
| `upstream` | `vernesong/mihomo` | `Alpha` | fetch-only，push URL 为 `DISABLED` |
| `missuo` | `missuo/mihomo` | `Alpha` | fetch-only，push URL 为 `DISABLED` |
| `qoli` | `qoli/mihomo-Alpha` | `Alpha` | fetch-only，push URL 为 `DISABLED` |

qoli 的 Git remote 保存在本地 `.git/config`，其他克隆需要首次配置：

```sh
git remote add qoli https://github.com/qoli/mihomo-Alpha.git
git remote set-url --push qoli DISABLED
git fetch qoli --prune --no-tags
```

后续更新先检查 `git log --no-merges Alpha..qoli/Alpha`、`git cherry -v Alpha qoli/Alpha`
及具体补丁。选择性移植的提交应保留作者和原始 SHA；未导入的提交仍可能出现在比较结果中，
须结合本记录判断，不能据此直接合并整个分支。

## qoli 审查：2026-10-29

- 本地基准：`24cc3b799512c7b49aee00db9b41181b01c107d4`。
- qoli 基准：`e860c272f9d5fca5efebd1a5078b94c1e8802976`，默认代码分支 `Alpha`。
- 共同祖先：`86ece76999099381aaee80cb1410e0a8ecd2eeac`。
- 比较时本地独有 182 个提交，qoli 独有 9 个非合并提交，作者均为 `Ronnie W. <llqoli@gmail.com>`。
- 集成范围：TCP 目的地址修复、发布流程中可复用的改进及对应验证；保持当前 Smart 选路策略、
  自用双平台构建矩阵和包版本来源。qoli 私有的维护规则、下载地址和部署验收材料不作为本项目配置。

| qoli 提交 | 内容 | 处理 | 依据 |
| --- | --- | --- | --- |
| [`efe02b91`](https://github.com/qoli/mihomo-Alpha/commit/efe02b912675b426d31e80967f8d03be09acc03c) | 建连成功后不关闭其他节点的旧连接 | 不移植 | 当前实现明确维护同一 SmartTarget 的单出口；删除关闭逻辑会改变这一约定。 |
| [`5f29934a`](https://github.com/qoli/mihomo-Alpha/commit/5f29934a07ff4589fc9d821dd6699d137e30bd6e) | 并发选点协调与探测分类 | 不移植 | 取消后的统计保护本地已有；旧协调器的 key 不区分 TCP/UDP，且将 403/405 统一视为成功，不符合当前隔离和探测分类。 |
| [`48e6b0c3`](https://github.com/qoli/mihomo-Alpha/commit/48e6b0c316f4ca32f94cd68fdc2235fd0238db12) | 活跃连接劣化监测、冷却与时序日志 | 不移植 | 低速判定无法区分传输完成后的空闲与真实故障；重复证据可触发关闭及五分钟节点冷却。 |
| [`02c0eaf8`](https://github.com/qoli/mihomo-Alpha/commit/02c0eaf88988d524cc2b03bb212250db09866cf6) | Alpha 分发与发布流程 | 适配移植 workflow | 采纳最小权限、安全版本输入、tag 校验、从源 commit 发布、手动 rolling 发布及校验和；保留本地矩阵、Docker 平台和包版本来源，省略 qoli 下载链接。 |
| [`651ca468`](https://github.com/qoli/mihomo-Alpha/commit/651ca46803a450f9d4ea99b21b815e07fef9fc5e) | fork 意图文档及 AGENTS.md | 不移植 | 描述 qoli 私有的行为和维护流程，本项目已有自己的规则。 |
| [`92844c60`](https://github.com/qoli/mihomo-Alpha/commit/92844c60b304a9c350ad192d1e88de1722063077) | UDP 首响应后再确定 winner | 不移植 | 已被 qoli 的 `dc902107` 回滚。 |
| [`dc902107`](https://github.com/qoli/mihomo-Alpha/commit/dc902107302505db81477f624eb864a36f14098a) | 回滚 UDP winner 改动 | 无需移植 | 与 `92844c60` 在 `adapter/outboundgroup` 的生产代码净差异为零；其余为 qoli 的回滚说明。 |
| [`ab654584`](https://github.com/qoli/mihomo-Alpha/commit/ab65458476de55da11da87e86586de9fee579cc8) | TCP 保留 DNS 映射的真实 IP | 移植代码与回归测试 | 通过已有 `Metadata.Pure()` 分离拨号与规则 metadata；原始 IP 供出站连接使用，域名继续用于规则和连接记录。 |
| [`e860c272`](https://github.com/qoli/mihomo-Alpha/commit/e860c272f9d5fca5efebd1a5078b94c1e8802976) | qoli DNS 修复的现场发布验收 | 不移植 | 证明的是 qoli 自身的二进制、路由器和浏览器环境，不能替代本项目验证。 |

### Smart 风险的代码依据

- 本地 `adapter/outboundgroup/smart.go` 的 `adoptUnwrapWinner`、`closeSameConnection`
  及 `smartDialBatchBounds` 有意在节点切换时维持同一目标的单出口，不能仅删除关闭逻辑。
- qoli 的 `smartSelectionFlightKey` 只有 config/group/target；本地 winner 和候选计算已按
  TCP/UDP 分开。其 `smartStatusProbeAccepted` 无条件接受 403/405，而本地
  `component/smart/response.go::ClassifyResponse` 会区分挑战、限流、区域限制和方法不支持。
- qoli 的 `smartMonitoredConn.sample` 使用累计下载量除以观察时长判定低速。
  例如 128 字节请求在一秒内已取得完整的 16 KiB 响应，之后保持连接空闲，到第三秒仍满足
  `sustained-low-throughput` 条件。此前同节点和域名的连接关闭后，第二条同样的正常连接
  可满足其确认条件，继而被关闭并触发冷却。该提交的 helper 测试没有覆盖“响应已完成”的区别。

以上未移植的 Smart 改动采用静态审查；风险来自实际代码路径推导，不作为运行验证结论。

## 验证范围

TCP 回归通过完整 tunnel、域名规则和本地 SOCKS5 握手检查线上目的地址。
原始测试在未修复代码上复现 mapped IPv4/IPv6 仍发出域名；移植后增加 DNSHosts IPv4/IPv6
及无可用映射 IP 的情况，共覆盖七种目的地址场景，并确认规则 metadata 的域名保留。

发布脚本通过 `actionlint`、YAML 解析及提取后的 shell 语法检查。使用隔离的 git/curl 模拟
执行九种版本/tag 场景，覆盖 rolling、新 tag、已有轻量/附注 tag、tag push、错误 tag 指向
及非法版本；另比较修改前后的完整 build matrix 和 Docker platforms，确认保持一致。
这些检查不等于 GitHub Actions 实际发布验收。

本次 Go 验证额外使用 `-modfile` 指向依赖文件的临时副本，保护工作区原有的 `go.sum` 改动。
完整普通/`with_gvisor` 套件采用 `.github/workflows/build.yml` 已有的
`CGO_ENABLED=0 SKIP_CONCURRENT_TEST=1 SKIP_INTEROP_TEST=1` 设置；race 检查单独运行 TCP 回归。

### 本次结果

环境：macOS ARM64、Go 1.27.3。临时 modfile 与工作区 `go.mod` 内容一致；原有 `go.sum`
已逐字节核对，未改变，也不纳入本次集成提交。

| 检查 | 结果 |
| --- | --- |
| 未修复代码运行原始 TCP 回归 | mapped IPv4/IPv6 失败，复现向 SOCKS 上游发送域名的问题 |
| 修复后的 TCP 目的地址回归 | 七种场景通过 |
| tunnel、outboundgroup、smart、DNS、executor 相关包 | 34 项通过，7 个包 |
| 普通完整套件，采用现有 release CI 环境 | 5039 项通过，189 个包 |
| `with_gvisor` 完整套件，采用相同 CI 环境 | 5039 项通过，189 个包 |
| TCP 回归 `-race -count=5` | 40 项通过，包含父测试计数 |
| `go vet ./...` | 通过 |
| workflow lint、YAML/shell 检查与九种版本/tag 场景 | 通过；构建矩阵和 Docker 平台列表与修改前相同 |
| `with_gvisor`、CGO 关闭的 Darwin ARM64 / Linux amd64-v3 构建 | 均通过；Linux 为交叉编译，未在 Linux 上运行 |
| Darwin 二进制 `-v` 与隔离的最小配置 `-t` | 通过 |
| `git diff --check` | 通过 |

首次未跳过并发压测的完整运行在 `TestInboundVless_XHTTP_H1_Encryption/stream-up`
出现失败。随后用集成前基准 `24cc3b79` 的 `tunnel/tunnel.go` 构建 overlay 对照，
未修改版本也在该组的 `nosplit/reuse/Concurrent` 出现连接重置及超时；当前版本单独复跑该组 48 项通过。
该组使用自有 `TestTunnel`，不经过本次修改的 TCP tunnel 处理函数。保留这一既有并发压测
不稳定记录，不把采用 CI 跳过设置的通过结果解释为所有压力场景均已通过。

本次仅做本地集成；未推送代码，也未触发 GitHub Actions 发布。

## qoli 审查：2026-11-30

本地基准为 `4e369995`，qoli 基准为 `3efcc30c`。两个仓库的直接上游都是
`vernesong/mihomo`，共同祖先为 `86ece769`。审查时上游 `Alpha` 的
`d7c67333` 已在本地历史中。找到 qoli 向共同上游发出的
[PR #15](https://github.com/vernesong/mihomo/pull/15)，仍处于开放状态，
对应 9 月旧版 Smart 连接轮换及监控变更。下列 11 个增量提交均为 qoli 自己的补丁。

| 来源提交（作者 Ronnie W.） | 本地处理 | 验证或依据 |
| --- | --- | --- |
| [`70b29c87`](https://github.com/qoli/mihomo-Alpha/commit/70b29c87fa7a4ef18378039b5c6568917ebe60a0) | 适配 LightGBM 定时重试 | 用本地 HTTP 服务截断首次模型下载。覆盖过期和缺失模型，下一轮 tick 均能保存新模型。 |
| [`a1c312ed`](https://github.com/qoli/mihomo-Alpha/commit/a1c312edc5896b944a85bb30ccf684177bb1ba70) | 适配 Smart UDP 拨号预算 | 让第一候选等到其 deadline，验证第二候选仍能建连和写入 UDP winner。预算切片耗尽不作为节点失败。 |
| [`70dcb22d`](https://github.com/qoli/mihomo-Alpha/commit/70dcb22d14d614442d20815515c5b47f6eff3593) | 适配 UDP 能力过滤 | 自动兜底和手动选点均覆盖 TCP-only 节点。返回明确的能力错误，避免实际发起拨号。 |
| [`2aa4c057`](https://github.com/qoli/mihomo-Alpha/commit/2aa4c057) · [`739ecb57`](https://github.com/qoli/mihomo-Alpha/commit/739ecb57) | 参考隔离测试 | qoli 的协议及地址族测试通过。本地已按协议分开缓存 winner，新增回归检查 UDP winner 不写入 TCP 键。本地 singleflight 合并的是候选查询，拨号失败由各请求自行处理，地址族选举补丁依赖 qoli 的协调器。 |
| [`fd988888`](https://github.com/qoli/mihomo-Alpha/commit/fd98888897dea82a8aa97436cb0de170e4f8c71e) | 适配 DoH 并发重置保护及 Smart 备用出口 | 8 个对同一失效 client 的重置复用同一个替代 client。备用出口的端到端结果见下。 |
| [`3efcc30c`](https://github.com/qoli/mihomo-Alpha/commit/3efcc30c) | 暂缓 UDP 无回包冷却 | qoli 的测试覆盖后续选点、手动选点、已回包后空闲等场景。其冷却按节点和 wildcard 生效，单个目的地无回包可影响同 wildcard 的其他目的地。本地尚无足够证据确定通用 UDP/443 的回包预期。 |
| [`003382c9`](https://github.com/qoli/mihomo-Alpha/commit/003382c9) · [`f2eb0e6d`](https://github.com/qoli/mihomo-Alpha/commit/f2eb0e6d) | 暂缓选路和流量监控改动 | qoli 的监控测试通过，覆盖关闭劣化连接及保留空闲和突发流量。这些改动把优先级及已有连接的生命周期交给不同策略，直接移植会改变本地单出口约定。 |
| [`73af7fcd`](https://github.com/qoli/mihomo-Alpha/commit/73af7fcd) · [`2abdb64e`](https://github.com/qoli/mihomo-Alpha/commit/2abdb64e) | 借鉴解包和运行验收 | 在 Apple Silicon 的 Linux AMD64 容器验证本地 AMD64-v3 产物。UPX 将解包后的体积从 62.21 MB 降至 16.33 MB，GZIP 从 23.02 MB 降至 16.33 MB。压缩校验、GZIP 解包后逐字节比较、`-v` 和最小配置测试通过。容器内连续五次 `-v` 耗时从 1.20 秒增至 14.64 秒。默认发布尚未启用 UPX，原生部署环境的启动耗时和内存成本尚未测量。 |

本地回归先用改动前行为对照，复现了更新协程退出、UDP 候选预算不足、
TCP-only 节点收到 UDP 拨号以及 DoH 重复重建。改动后相关回归以 `-race -count=5` 通过。
普通及 `with_gvisor` 全仓测试按发布 CI 的跳过设置通过，三个改动包通过 `go vet`。

### 剩余 Smart 改动的本地对照

- [qoli `fd988888`](https://github.com/qoli/mihomo-Alpha/commit/fd98888897dea82a8aa97436cb0de170e4f8c71e) 的备用出口已适配。通过实际 Smart 组及本地 TLS 服务分别卡住 TLS 握手和 DoH 响应。基线在 750 ms 截止时间耗尽，适配后约 380 ms 返回并在下一次查询复用备用连接。主出口正常或手动固定时未拨备用节点。适用范围为显式指向 Smart 的 HTTPS DNS，包括经 selector 指向 Smart。HTTP/3 和规则路由沿用已有路径。
- [qoli `2aa4c057`](https://github.com/qoli/mihomo-Alpha/commit/2aa4c057) · [`739ecb57`](https://github.com/qoli/mihomo-Alpha/commit/739ecb57) 的隔离场景已在本地补测。同一 Smart 目标的 IPv4 拨号挂起时，IPv6 可独立完成。另复现 UDP 换点使同目标的 TCP tracker 被关闭，正常 winner 切换已按协议隔离。
- [qoli `3efcc30c`](https://github.com/qoli/mihomo-Alpha/commit/3efcc30c) 的 UDP 测试验证了下一会话绕行和原会话接收迟到回包。追加的对照中，`working.example.org` 在唯一出口上原可拨号，模拟 `silent.example.org` 无回包后，二者同被 wildcard 冷却拒绝。暂缓采用。
- [qoli `003382c9`](https://github.com/qoli/mihomo-Alpha/commit/003382c9) · [`f2eb0e6d`](https://github.com/qoli/mihomo-Alpha/commit/f2eb0e6d) 在其分支通过了模拟低速关闭及空闲、突发流量保留测试。保持已有连接与本地同协议单出口要求有冲突，关闭持续低速连接的真实播放器恢复收益尚未测量。暂缓采用。

单出口对照补测了 qoli 的 UDP 视频低速重选。唯一支持 UDP 的节点持续传输 8 KiB/s，
三秒后会话被关闭，冷却期间重拨失败。原测试提供第二个支持 UDP 的节点时，新的会话可以切换。
两组均为模拟流量，真实 YouTube 播放的卡顿和恢复时间尚未实测。

## qoli Smart maintenance 审查（2026-12-04）

维护仓库 `qoli/mihomo-smart-maintenance` 的 `b337f29` 与本项目使用同一上游基线
`d7c67333`。本地对照基准为 `3d736d3c`。按补丁职责适配到本地 Smart 实现。

| 补丁 | 来源提交 | 采纳结果与验证 |
| --- | --- | --- |
| 0020 | `55556ba` | 已取消或尚未开始便到期的 TCP 拨号保留缓存。实际超时仅失效本次读到的缓存实例。并发测试覆盖晚到的失败和同名替换。 |
| 0021 | `84a188f` | 洪峰保护期间仅记录实际尝试的自动 TCP 候选，按目标和目的地址隔离。50 和 2,377 个候选的测试均在一轮内找到最后一个可用出口。 |
| 0022 | `84a188f` | 全部实际拨号都返回 HTTP CONNECT 5xx 时，先复测尝试过的出口。本地 CONNECT 对照中健康出口只收到一次局部探测，provider 全量检查从一次降到零。混合错误和复测失败仍执行全检。 |
| 0023 | `84a188f` | 缓存路径按成员快照索引，冷选点排序移动整数索引。Apple M4 上 2,377 节点的缓存选点中位耗时约从 21.7 μs 降到 0.50 μs，冷选点分配从 197,888 B/op 降到 118,592 B/op。 |
| 0024 | `1f61499` | 吸收有限后台复测与下一次请求优先尝试已恢复的出口。受控对照中连续超时改为第二个请求收到备用出口的业务数据。复测与原请求的拨号预算独立，手动选点不触发复测。 |
| 0025 | `4ff529b` | 暂缓按历史成功优先。对方 VM 对照中无历史记录的唯一恢复出口多等约五秒。 |
| 0026 | `d355d1a` | 排除该实验候选。对方两个晚恢复案例延迟从约五秒退化到三十秒内未交付。 |
| 0027 | `54d4480` | 暂缓额外预探测。对方 VM 的 P95 改善约 2.53 秒，健康 CONNECT 增加约 16%。 |
| 0028 | `b337f29` | 暂缓。减少 `0027` 的预探测开销，依赖其预探测流程。 |

0025 至 0028 的 VM 数据来自维护仓库的实验记录。本地验证使用合成候选与回环代理。

### 复审补充

- 0021 的探索在相同优先级内优先尝试本轮尚未拨号的出口，并在候选上限内保留各优先级的代表。复审用例覆盖高优先级已尝试出口与低优先级未尝试出口同时存在的情形。
- 0022 中同批出现截止时间错误和其他拨号失败时，保留其他错误用于健康检查分类。
- 0023 的缓存索引保留本地原有的同名末项匹配，测试验证 provider 用新对象替换同名成员后能立即查到新对象。对方使用同名首项，属于行为差异。
- 0024 的单出口请求现在能在原拨号期限内收到同目标的后台复测信号，并从当前候选重新选择一次。原出口先成功时可以立即交付。复审用例在原出口开始拨号后才释放复测结果，并检查备用出口的业务数据。后台复测按 provider 顺序分段轮询。

### 0025、0027、0028 组合适配

以 `62f62a50` 为基线。保留原普通探测批的组成和游标。`0025` 的同 URL 成功历史用于额外预探测的候选集合。沿用 `0027` 的请求内预探测和条件发布，以及 `0028` 的分波机制。只有业务拨号成功并被请求接纳才发布对应健康记录，也才因成功取消剩余预探测。普通探测批全部未恢复且有已知历史候选时才启动预探测。

### 0014、0015、0027 后续适配

- `0014`（`c480758a`）：TCP 拨号共用调用方与核心上限中较早的期限。历史耗时用于控制候选启动时机，前批提前失败也可立即推进。真实拨号错误保留在错误链中，未交付连接会关闭。历史 4 ms、实际耗时 75 ms、总预算 400 ms 的回归用例可交付业务数据。
- `0015`（`c480758a`）：高优先级成员重新可用、健康历史发现近期故障或到达组检查周期时触发重选。候选上限内保留健康的原出口和各倍率层代表。缓存发布核对本次选择的缓存身份，出口切换沿用本地同目标同协议单出口策略。
- `0027`（`54d44806`）：普通探测批出现连接重置、探测到期或混合不确定结果时，跳过额外预探测。成员换代使旧批失效。正式回归覆盖明确失败后提前交付、不确定结果下零预探测，以及正常轮次发现晚恢复出口。

2,377 节点的无优先规则选点基准中，缓存命中分配由 504 B/op、8 次降为 416 B/op、5 次，冷选点约由 118,593 B/op、27 次降为 118,505 B/op、24 次。两次运行的计时波动较大，分配数据更稳定。测试使用本地可控连接，未在 iStoreOS 重测。

受控对照使用 100 和 2,377 个候选，分别重复 10 和 3 轮，每轮覆盖 5 种故障场景并验证业务字节。100 节点组中，历史出口的中位交付时间从约 2,706 ms 降至 427 ms。无历史唯一出口约 101 ms，健康探测 10 次。晚恢复约 752 ms，健康探测 20 次，后二者均与基线相当。2,377 节点组中，历史出口的中位交付时间从约 3,356 ms 降至 427 ms，健康探测从 50 次降至 11 次。另有回归覆盖预探测拒绝后保留普通轮次、首波业务拨号拒绝或挂起时由第二波交付，以及真实 HTTP 健康探测的延迟发布。这些结果来自本地受控对照，未在 iStoreOS VM 重测。

## Smart 观测、连接生命周期和外部带宽

以 `qoli/mihomo-smart-maintenance` 的 `d3b7547` 为最新来源，适配 `0008`、`0010–0011`、
`0029–0041` 的行为契约。继续复用 tracker 字节计数、manager 共用时钟及其已有的连接级吞吐窗口。
外部选路不绕开当前候选资格、手动选择、原请求期限和原生 winner；首选仅获得按预算限制的先行，
真实拨号结果仍与实际交付分开记录。新 winner 仅在读取的缓存实例、配置和 provider 成员世代仍有效时发布。
TCP/UDP 分别校验迟到拨号结果；Google Video、Twitch HLS 与同规则下其他流量使用独立 winner。

三项配置均默认关闭。下面的 Smart 组选项可以加入现有代理组。

```yaml
experimental:
  smart-traffic-observation: true

proxy-groups:
  - name: SMART
    type: smart
    use: [my-provider]
    preserve-active-connections: true
    reconnect-on-download-degradation: true
```

- `smart-traffic-observation` 通过控制器的 debug 日志输出 `SmartTiming`、
  `SmartObservation`、`SmartThroughput`、`SmartDecision` 和 `TrafficSample`。数据包含客户端地址、目的地和
  代理链。UDP/443 在达到发送量及等待门槛后可上报无回包；该事件仅表示观察窗口内未见回包，
  不算失败，迟到的包仍正常交付。决策/交付事件共用 `flow_id`，并记录跟踪器 ID、首响应、
  有效吞吐和关闭结果；仅用于可归因的非内部 Smart 流，且不包含订阅或证据中的源主机列表。
  流量窗口以批次和分片编号输出。消费端应将缺失分片记为未知。
- `preserve-active-connections` 使普通 winner 变化和站点换 key 只影响新请求。
  显式封锁和现有强制处置仍可关闭连接。
- `reconnect-on-download-degradation` 要求同时开启 `preserve-active-connections`。
  仅处理 YouTube `googlevideo.com` 和 Twitch `hls.ttvnw.net` 的自动 TCP 连接。
  连续下行出现持续相对降速且有健康替代出口时，关闭该流并对同目的、端口和地址族短期绕开
  该节点。客户端负责重连。关闭或清除缓存时保留其他连接与较新的 winner 实例。

控制器 `GET /smart/external-rewards` 返回运行实例、配置世代和当前 revision。
快照发布端通过同一路径 `PUT` 提交 `schema_version: 1` 的完整快照，并使用当前
revision 作为 `base_revision`。支持 `observe`／`positive_bandwidth_v2`
和 `apply`／`relative_bandwidth_v1`。配置重载或 provider 换代后应重新获取快照身份。
应用模式另外要求组启用 `preserve-active-connections`，并将核心数据目录中的
`smart-external-rewards-applied.json` 设为 JSON 布尔值 `true`。可重载核心配置，
或调用 `POST /smart/external-rewards/policy/reload`。发布快照无法开启此开关。
`SmartExternalReward` 中的排名是拨号前的偏好，选中回执表示通道建立。

### Smart 三阶段适配（2026-12-13）

对照 `mihomo@d2c3fe8b` 与维护库 `d3b7547`（`0007`、`0013–0014`、`0017–0018`、
`0029`、`0034` 修订及 `0037–0041`，增量提交 `4f437c4`、`cfd2a3f`、`5dfa6f4`、`d3b7547`）。

1. **原生选路**。UDP 子期限耗尽或适配器同时返回 socket 与错误时关闭该 socket。迟到的请求不能覆盖或删除另一请求选出的实例。443 上的 Google Video、Twitch HLS 各自与普通流量隔离，仍沿用原生规则/ASN 历史。TCP 健康命中与普通冷启动不等待。近期同目的地失败、处于洪峰或有恢复批次时，一个请求优先探索；同目的地、地址族、成员快照的其他请求最多等待剩余预算的三分之一且不超过 200 ms，再独立建连。预算不足 100 ms 时不等待。首次无历史的故障不保证减少并发尝试。
2. **偏好与回退**。可选 `policy-priority-sort-only: true` 让倍率作为偏好而不是硬分层，冷排序使用延迟除以倍率，已有模型权重不重复乘倍率。外部首选不会写入普通 winner；普通外部偏好的 TCP 拨号最迟在剩余预算三分之一时启动备用，明确失败提前启动，首选仍可在原期限内胜出。同次尝试去重。两分钟内同组、同协议的探索首选两次发生明确传输错误且各自替补成功，下一分钟仅跳过该出口的探索（每组每协议最多 64 条）。取消、超时、竞速落败、策略变化和全败均不是该避让的依据。
3. **结果反馈**。选路回执提供 `selection_comparison` 中的 `unweighted_first`、`full_reward_first`、`weighted_first`、`preferred_node`、`preferred_evidence`、`fallback_reason`、`preferred_attempt_ms`、`fallback_elapsed_ms` 和 `selection_elapsed_ms`。缺失表示未观测，0 表示不足 1 ms。顶层 `chains` 是实际交付的链，`preferred_dial_fallback` 表示首选未交付。回执的 `flow_id` 关联 `SmartDecision` 的关闭记录与 `tracker_id`。TCP 首响应从通道就绪计，UDP 从首次发送计，不等同于应用层请求时延。吞吐需要至少两个连续完整的 3 秒下行窗口，使用相邻窗口较小值的均值。混合 UDP 目的地、无有效响应、主动取消、链或世代不匹配不计正样本。

#### 发布方可选扩展

先用 `GET /smart/external-rewards?summary=true` 确认 `supports_request_policy` 和 `supports_evidence_scope`。以下是 `apply` 快照的**附加字段**，不是独立请求体：

```json
{
  "request_policy": {
    "version": "request_purpose_v1",
    "default_factor": 0.5,
    "rules": [
      {"host":"video.example.org", "match":"suffix", "purpose":"media", "factor":1},
      {"host":"api.example.org", "match":"exact", "group":"SMART", "purpose":"latency", "factor":0.2}
    ]
  }
}
```

规则数 1–128，系数 `(0,1]`，用途为 `general`、`download`、`media`、`communication`、`latency`。精确匹配优先，其次最长后缀，再按指定组到 Smart 的距离。无效规则或证据类型拒绝整份快照。未指定 `evidence_kind` 的条目保持来源、Host、协议、地址族和完整分组链精确匹配；只有带用途策略的快照可以指定以下类型：

- `known_bandwidth`：同配置、同 Smart 组、同协议及地址族内可跨主机、来源及外层分组复用。
- `unclassified_sustained`、`unclassified_distinct_flows`：在上述边界内，同源同主机、仅同主机、仅同源、均不同的范围系数依次为 1、0.75、0.5、0。

发布时按组、协议、地址族与出口构建索引。每个出口只取一份经过衰减、范围折扣且未撤销的最佳证据，再乘用途及校准系数；证据不会累加或延期。探索按 Smart 组及协议计次，旧格式仍按服务范围计次。

开启观测或应用加分时，代理组 JSON 的 `smart-feedback` 提供当前配置下按协议/用途分组的 `native`、`reward`、`trial`、`fallback` 汇总。校准只作用于 `request_purpose_v1`，不会改变默认选路或持久化模型。统计仅存内存，每组最多 32 个桶，15 分钟无新样本即过期。原生与对照路径各有至少 20 个有效响应后才比较；下载和媒体的速率比较还需各有 20 个持续传输样本。基线为每 10 次探索一次，结果较差时降至每 20 次、较好时提高到每 5 次；先行时间和额外奖励的校准倍率限于 0.5–1。以上是本地保守参数，不是实网收益承诺。

### Smart 条件备援与探索反馈（2026-12-16）

本地基准 `8f365e19`，维护库 `9e94cc6`。本轮适配 A42–A47，沿用本地请求主机校验、地址族隔离和原生选举。

- **条件备援**。在主 Smart 组中同时设置 `fallback-group: smart-all` 与 `fallback-on: [no-eligible-candidate, dial-failed]`。目标必须是单独定义的 Smart 组，配置解析会检查循环依赖。两种事件可单选。前者涵盖空 Provider 和无健康候选，显式 REJECT 仍是出口。后者给主池分配最多一半剩余时间。TCP 建连或 UDP 通道交付后不再触发备援。手动固定、取消和策略拒绝均不转交。自动备援按名称跳过本轮已启动的出口，备援成功只更新备援组的 winner。组状态提供 `fallbackGroup` 和 `fallbackOn`。
- **UDP 探索**。带有效 `x-localclash-source` 的端点使用进程内 HMAC 标识。两小时内三次首选超时且替补交付后，优先尝试其他合格出口，仍保留最后一个可用出口。只有较新胜出通道在成功写入后收到有效回包才清除超时记录。记录按组隔离，配置重载时保留，进程重启或关闭奖励后清空。回执用 `udp_first_before_id`、`udp_preferred_id`、`udp_winner_id` 和 `udp_deprioritized` 表示降序前后首选、交付端点和降序数量。
- **带宽证据**。`general` 请求与 `known_bandwidth` 证据的来源和主机均已知且均不同时，范围系数为 0.25。控制器通过 `supports_bandwidth_proof_id` 声明支持可选的不可变证据 ID。每份快照内的 `bandwidth_proof_id` 须唯一且为 64 位小写十六进制。同来源、跨主机的未分类证据在过去 30 秒内已为同一目的主机交付三次普通 general 首选后，额外乘 0.5。替补成功仍计入原首选，探索不计数。缺少 ID 时不做复用折扣。`selection_comparison.weights` 提供同一候选集的名次、权重差和折扣前首位。
- **TCP 探索**。备用启动等待取剩余期限一半和 2 秒上限的较小值。按配置、组、节点统计最近 30 分钟内最多 16 次完整 2 秒计划的交付。至少 8 次后，竞速落败率达到 40% 或 60% 时，上限分别降至 1750 或 1500 ms。缩短三次后恢复 2 秒复测。明确传输错误、期限不足与缩短后的结果不写入基准。回执的 `tcp_trial_wait` 记录样本、落败数、上限与计划等待时间。

### Smart 线路身份与交付反馈

维护仓库对照至 `eb7d2e5`。本地按功能适配，未直接套用补丁栈。

- `3dfbffb` 的线路指纹用于区分同名换线与同线改名。手动操作仍按节点名生效。
- `6d1963f` 的交接与缓存版本检查对应本地 `InvalidateUnwrapResult`。迟到的失败只能撤销该次请求持有的版本。
- `fee478c` 的 UDP 试用反馈用于区分通道交付和真实回包。本地保留已有的组内三次超时门槛，复用现有历史表。普通组的短期无回包判断按业务隔离。

配置含义、模块边界、反馈时序和验证方法见 [Smart 选路与交付](smart-routing.md)。

### 2026-12-21 外部奖励时效

对照 Ronnie W. 的 `6bd81e54044dc36ef1ff2c142b9017ac16301cd8`，将组内试用轮换的五分钟期限与外部奖励的有效期分离。回归测试覆盖证据原始时间、到期边界、重复发布不得续期和轮换状态清理。

保留当前发布协议的两分钟半衰期、五分钟有效期。维护库的二十分钟半衰期和三十三分钟有效期会改变发布端与接收端对分值、到期时间的校验约定，需双方同步变更。普通 Smart 组的实际交付统计独立维护。
