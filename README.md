# guanlan-compute（公开计算库）

只放观澜每日盘后计算的代码、workflow 与公开行情/基金净值数据，利用公开仓库 Actions 免费额度运行。

不放：个人持仓/成本/盈亏、密钥、Cloudflare/Access/D1 后台配置、网站前端与个人记录。那些继续留在私有库。

刷新脚本：

- `scripts/daily_compute.py`：9 个股票池盘后扫描、行业强弱、市场广度；
  历史库存在时做每日增量合并。
- `scripts/fund_incremental.py`：TMX 更新 79 只基金净值增量
  （历史文件冻结，只写 `incremental.json` + `index.json`，日期核对不过整批不写）。
- `scripts/history_store.py`：全市场历史日线库重建/补齐与校验。

数据回流与切换顺序见 `docs/data-reflux.md`。在全量种子、历史库和
私有站 Worker 代理核验完成前，不要把 Cloudflare 闹钟切到本库。
