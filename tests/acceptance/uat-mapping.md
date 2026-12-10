# UAT 旅程 → 现有载体归属登记

设计依据：`tsic/foreman-design@2bb0af7e5d358c1862821da86e9dc660ee9f69f7` 的 `docs/verification/uat.md`（6 个旅程）与本仓现有 `uat-*-cluster.sh`。登记依据是 TSI-5114 的 v4 映射（`TSI-5114-feature-point-mapping-v4.md` §2）。

本表只登记归属和缺证，不改名、不新建载体、不动产品判据：UAT 是真实部署旅程，**不迁成单测、不以单测冒充**。旧脚本继续作为唯一 UAT 证据保留；Go 侧 `uat_scenarios_carrier_test.go`、`uat_run_status_guard_test.go` 是夹具自守卫，不属于任何旅程证据。

| 设计旅程 | 判据 | 现有载体的实际观察 | 现行缺证（运行未取证） |
|---|---|---|---|
| `TC-uat-deploy` | AC03、AC13、AC15 | `uat-protocol-01-cluster.sh`：接管不改上游（镜像身份面、版本一致、一条任务注册→claim→start→回报）；`uat-capacity-01-cluster.sh`：弹性并发由 cap 决定 | 按 SCN-1「接入来源与环境 + 既有部署切流」组织（V2-C27 切流门禁）、同步前空态、验证后对象可选 |
| `TC-uat-first-task` | AC03、AC12、AC14、AC16、AC19 | `uat-lifecycle-01-cluster.sh`：四终态类各一条任务的 Foreman 投影、server 侧 run、终态后 Job/Secret 清理 | 「绑定与预览→检查就绪并提交→查看执行与结果」控制台真实入口走查；进行中归属与完成入历史 |
| `TC-uat-cli-config` | AC04、AC05、AC17、AC18、AC20 | 无对应脚本 | 整旅程运行未取证：发布/配置管理真实入口、影响摘要、Secret 只回显引用 |
| `TC-uat-errors` | AC01、AC19、AC22 | `uat-recovery-01-cluster.sh`：重启/故障窗内任务不丢不重（终态恰好一次、start 事实至多一次）——不判就绪阻因、权限拒绝或准备失败定位 | SCN-4 的阻因显示/修复入口、双 CLI 逐份阻断至预算耗尽后原尝试失败回报、越权拒绝不泄漏 |
| `TC-uat-restart` | AC06、AC09、AC10、AC21 | 同上 `uat-recovery-01-cluster.sh` 的不丢不重观察 | 「不重跑业务、仅补原终态」、旧绑定版本可追溯、未知槽仍隔离、来源/循环健康分别可见 |
| `TC-uat-cleanup` | AC11、AC15、AC21 | `uat-cache-01-cluster.sh`：同节点重复任务不重克隆（复用 `tc09_cache_01_cluster.sh` 的标记判定）——不判排空、引用/未知阻止删除或退役边界 | SCN-6 排空与清理走查（引用/未知阻止删除、退役不删主机文件、跨域及在途 roots 保留） |

未在此表登记的旧命名脚本（`uat-observability-01-cluster.sh` 等）同样保留：它们是现有运行工作的载体，命名与本表不一一对应，但**不因此改名为设计旅程名**，也不派生新的 UAT 单测。UAT 的补齐属于后续运行验收工作，不在本次单测补齐范围内。
