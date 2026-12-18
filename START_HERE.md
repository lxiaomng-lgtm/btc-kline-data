# BTC 研究共享中心

建立日期：2026-12-18（北京时间）。这是研究资料的导航和跨会话交接入口，不是交易策略、账户账本或实时行情源。

## 从这里开始

| 文件 | 用途 |
|---|---|
| [DATA_INDEX.json](research/shared/DATA_INDEX.json) | 现有数据的分支、路径、来源、覆盖和验证状态 |
| [DATA_REQUESTS.md](research/shared/DATA_REQUESTS.md) | 缺什么、具体怎么补、优先级及需要用户协助的条件 |
| [RESEARCH_STATUS.md](research/shared/RESEARCH_STATUS.md) | 研究任务及实际进度 |
| [STRATEGY_INDEX.json](research/shared/STRATEGY_INDEX.json) | 冻结规则和权限边界索引，不是新交易规则 |
| [LATEST_CONCLUSIONS.md](research/shared/LATEST_CONCLUSIONS.md) | 已读研究结果、待验证结果和不能得出的结论 |
| [HANDOVER.md](research/shared/HANDOVER.md) | 下一次会话如何承接、写入和验收 |

## 使用原则

- 先读取本入口和 DATA_REQUESTS，再取数据；历史资料优先从 DATA_INDEX 指定的真实分支读取，不重复请求用户。
- 实时行情、日报和持续研究状态必须直接读取 main 最新版本，而非此分支的旧快照：[latest.json](https://github.com/lxiaomng-lgtm/btc-kline-data/blob/main/latest.json)、[btc_daily.json](https://github.com/lxiaomng-lgtm/btc-kline-data/blob/main/btc_daily.json)。
- 五份暴跌原始研究文件仍位于原专项分支，不复制、不改写：[专项研究目录](https://github.com/lxiaomng-lgtm/btc-kline-data/tree/research-btc-drops-20261205-1215/research/event_studies/2026-12-05_vs_2026-12-15)。
- 本中心只存索引、公开研究需求、状态、交接；不发布私人账本、余额、凭证、API key 等。
- 日报、ETF 调度、原冻结策略与账本不变；此中心未设置自动更新。
