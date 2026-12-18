# D09 反弹与回落｜部分完成
北京时间 2026-12-17 00:00 至 18 日 08:00。K线左闭右开，OI 和费率含终点。sources.txt 每行列出原始文件名主干、UTC 接收时间和完整官方请求。Unix 毫秒，Bitstamp 为秒。无插值。运行 Python 3 的 python funding_and_liq.py 可离线重建七张 CSV。SHA256SUMS 覆盖主数据及脚本。

## 复算
- raw/bit* 为 Bitstamp BTC/USD，spot* 和 perp* 为 Binance BTCUSDT 现货与线性永续，mark* 与 im* 为线性与反向标记价。各 1920 根连续 1m，invmark 为反向 5m。币安数组从索引 0 起为开盘时间、开高低收、量、结束时间、报价量、笔数、主动买量、主动买报价量、保留位。minutes.csv 的 BTC 净差为 2×主动买量−总量，两个 CVD 自起点分别从零累计，收益为每根开收变化百分比。
- positions.csv 来自 oi* 与 inv1* 各 385 个连续 5m 快照。BTCUSDT 的原生 BTC 与名义 USDT 分列，未当作美元。BTCUSD_PERP 原生张数乘 spec.json 每张 100 USD 得美元面值，交易所另给 BTC 价值。同步取同刻开盘标记，末点开盘留空，另见 fund* 与 invfund 的结算标记。funding.csv 两合约各 5 次实际结算，费率为小数，保留毫秒偏移。无历史预测。
- OKX BTC-USDT-SWAP 线性永续。raw/okx_*.json 保留每页原始 details，键 HH_PP 对应 sources 中 zHH_PP（从起点算的小时和页序），空页未存。仅取本小时内事件，4182 条完整记录无重复，按 posSide 分向，sz 乘 okspec 的 0.01 BTC，bkPx 为破产价。liquidations.csv 为事件，liq_1m.csv 无记录留空。最早 17 日 08:48:03.415，最晚 18 日 07:53:54.364。17 日 09:00 起另按连续翻页交叉检查，独有 72 条，按小时独有 70 条，见 pagination_check.json（附加文件，未计入主校验表）。无唯一订单号，未合并。仅样本，不能视作全量或币安清算。币安 allForceOrders 返回错误页，17 日归档 NoSuchKey。
- windows.csv 与 supplement.csv 按类型及起止时间对齐。grid 从起点切完整 45/180/1440 分钟，trailing 截至 08:00。清算为已见合计，partial 覆盖不足，sample 仍可能漏报。按分钟收盘最高及随后最低定位，02:13 和 07:40 收盘边界，四舍五入对齐至 5m。事后划分。

## 对照
起点到 18 日 02:15 现货涨 8.42%，线性 OI 净减 1587.724 BTC，但现货净买 4675.23 BTC，H1 的现货疲弱条件不成立。至 07:40 回落 3.99%，永续净卖 5288.345 BTC，线性 OI 减 1619.605 BTC，反向面值增 607.05 万美元。OKX 样本多头清算 194.17 BTC、空头 8.88 BTC。线性市场更符合减仓伴随卖压，不能据此判断开仓方向。07:40 至 08:00 反弹 0.55% 但线性 OI 继续减少。
与 [D03 报告](https://github.com/lxiaomng-lgtm/btc-kline-data/tree/research-btc-drops-20261205-1215/research/event_studies/2026-12-05_vs_2026-12-15) 的定性对照更接近 5 日反弹中仍减仓，未见 15 日式仓位同步恢复。样本、时间长度不同，未合并。缺其他交易所完整同口径序列、线性直接 USD、预测费率和全窗清算。