# 数据回流方案（切换触发前核验）

## 结论

公开库只计算并提交公开行情数据，不持有写回私有库的 token。
私有看盘站继续由 Cloudflare Access 保护；Worker 只把下列公开数据路径
代理到本库 `main` 的 raw 文件，失败时回退站点自带静态资源：

- `/data/meta.json`
- `/data/scan-*.json`
- `/data/sectors.json`
- `/data/breadth.json`
- `/data/profiles.json`
- `/fund-data/*.json`（79 只历史文件、`index.json`、`incremental.json`）
- `/history/index.json`、`/history/shard-*.json`（历史库全量重建并校验后再启用）

不要代理 `/data/backtest.json` 与回测档案：它们不是每日刷新脚本产物，
继续留在私有站静态资源中。

## Worker 改法要点

1. 在现有 `fetch` 入口、`/api/` 分发之前拦截上列 GET 路径。
2. 文件名用白名单正则校验，禁止 `..` 和任意路径透传。
3. 上游固定为
   `https://raw.githubusercontent.com/jitrocky/guanlan-compute/main/free` + pathname。
4. 上游 200 才返回，并设置短缓存（建议 `max-age=300`）；
   上游失败、超时或非 200 时回退 `env.ASSETS.fetch(request)`，
   避免公开库短暂不可用时看盘站整页无数据。
5. `/api/history-db` 与扫描池读取目前走 `env.ASSETS`，也要改走同一
   公开数据读取函数，否则页面数据新、接口数据旧。
6. 基金页面直接读 `/fund-data/*`，代理后自动跟随公开库增量。

## 切换顺序（不要跳步）

1. 推送本库代码、workflow、基金种子与 profiles 种子。
2. 手动冒烟运行 daily-compute（小池 + funds），确认 Actions 成功、
   bot 提交回本库、raw 文件可读、meta 日期推进。
3. 手动全量建种子：daily-compute 用 `shard_count=1` 跑 9 池，
   确认 all_us/all_ca 覆盖率接近私有库当前水平；之后日常恢复 5 分片。
4. 手动运行 history-full 全量重建并 `--verify` 通过；
   在此之前 Worker 只代理 data/fund-data，history 继续用私有站静态资源。
5. 私有站 Worker 上线公开数据代理并实测页面、基金、历史接口日期。
6. 最后才把 Cloudflare cron-dispatch 的观澜目标从
   `guanlan-market-terminal` 改为 `guanlan-compute`。
   闹钟现有 inputs（pools/full/funds）本库 workflow 已兼容。
7. 切换后首个工作日 21:00 核验：只触发一次、meta 日期推进、
   看盘站显示新日期；私有库不再产生 daily compute 提交。

## 风险与边界

- 公开库会公开策略计算代码、股票池、公开行情与基金净值；
  不放持仓、成本、盈亏、密钥、Access/D1 配置和个人记录。
- Yahoo/TMX 为公开数据源，失败如实记录，不填充假数据。
- 基金用 TMX 增量脚本更新 79 只（Mackenzie + AGF），
  历史文件冻结、只写 incremental/index；整批日期核对不过不写。
- 历史库约 124MB，全量重建耗时长；未完成前不要宣称历史已迁移。
