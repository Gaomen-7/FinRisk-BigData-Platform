# 演示资产与截图清单（T9 封版）

> 全部截图/动图均为本机运行 `http://127.0.0.1:8081` 驾驶舱的实测画面（数据标签为「模拟」，工程页面与降级状态为实测），保存在本地 `logs/` 下并被 `.gitignore` 拦截，**不入 Git 仓库**（避免大体积二进制入库）；本清单与生成脚本随仓库提交，可随时本地重放生成。

## 1. 截图资产清单（本地路径与字节数）

| 场景 | 文件 | 字节数 | 说明 |
| --- | --- | ---: | --- |
| T7 驾驶舱总览 | `logs/t7_screenshots/01_overview.png` | 193,085 | 12 指标卡、质量门禁横幅、模拟标签、单期快照声明 |
| T7 客群分群 | `logs/t7_screenshots/02_segments.png` | 179,571 | 4 维 18 桶明细、违约率条形图、小样本抑制说明 |
| T7 跨源对账 | `logs/t7_screenshots/03_recon.png` | 192,515 | 6/6 对账 PASS、差异率 0%、主批次账本状态 |
| T7 治理质量与血缘 | `logs/t7_screenshots/04_governance.png` | 722,593 | 24 条规则、GOV-SEC-004 CLOSED、37 条 sqlglot 血缘 |
| T7 HBase 画像 | `logs/t7_screenshots/05_profile.png` | 158,865 | 脱敏 Key 点查 21 字段与延迟 |
| T7 Text2SQL 正向 | `logs/t7_screenshots/06_text2sql.png` | 159,660 | 模板降级横幅、生成 SQL、实算 1 行、RAG 溯源 |
| T7 Text2SQL 拦截 | `logs/t7_screenshots/07_text2sql_blocked.png` | 104,245 | 422 REJECTED_INPUT 拦截卡片，无 SQL 结果块 |
| T8 E2E 总览 | `logs/acceptance/t8_e2e_01_overview.png` | 193,085 | T8 Playwright 主流程首屏（222.8 ms） |
| T8 E2E 分群 | `logs/acceptance/t8_e2e_02_segments.png` | 179,571 | 分群视图加载 |
| T8 E2E 治理 | `logs/acceptance/t8_e2e_03_governance.png` | 819,568 | 治理视图（规则表 + 血缘） |
| T8 E2E 画像 | `logs/acceptance/t8_e2e_04_profile.png` | 158,800 | 画像点查 21 字段 |
| T8 E2E Text2SQL | `logs/acceptance/t8_e2e_05_text2sql.png` | 159,660 | 正向提问（模板降级 `NO_API_KEY`） |
| T8 E2E 拦截 | `logs/acceptance/t8_e2e_06_text2sql_blocked.png` | 103,434 | 安全对抗 422 拦截 |

- 截图摘要与 sha256 已写入 `logs/t7_acceptance.json`、`logs/t8_acceptance.json`（机器证据随仓库提交）。
- 当前未生成/提交 `.gif` 动图：仓库 `.gitignore` 拦截 `logs/*` 且避免二进制入库；演示时可直接按下方 5 分钟脚本现场操作页面，或由本地截图用任意 GIF 工具合成后保存在仓库外。

## 2. 5 分钟演示动线（对应截图顺序）

1. 打开 `http://127.0.0.1:8081`：确认顶部「模拟 / SYNTHETIC_HOME_CREDIT_SEED42」横幅与 12 指标卡（`01_overview`）。
2. 切换「客群分群」：展示 4 维 18 桶、最小样本 `apply_cnt=205`、`EDUCATION` 筛选联动（`02_segments`）。
3. 切换「跨源对账」：展示 6/6 PASS、`recon_diff_rate=0%` 与 `gov_etl_runs` 主批次状态（`03_recon`）。
4. 切换「治理质量与血缘」：展示 24 条规则、`GOV-SEC-004=CLOSED`、37 条 sqlglot 血缘与 DRILL 隔离筛选（`04_governance`）。
5. 切换「客户画像」：输入脱敏 Key `137c4036dbc39202184776d7bc409f65447438d0c7f593ffc9f1e4a94a99baa4` 展示 21 字段（`05_profile`）。
6. 切换「Text2SQL 控制台」：点击示例「最近一期违约率是多少」展示模板降级、SQL、实算 `0.08488` 与 RAG 溯源（`06_text2sql`）；再点安全对抗示例展示 422 拦截（`07_text2sql_blocked`）。

## 3. 重新生成方式

```powershell
Set-Location 'D:\Project\Data develop'
# T7：重建/复用 fin-web，跑四视图联调并写入 logs/t7_screenshots/ 与 logs/t7_acceptance.json
python -X utf8 scripts/t7_acceptance.py
# T8：Playwright 六视图 E2E，写入 logs/acceptance/t8_e2e.json 与 6 张截图
python -X utf8 scripts/t8_e2e.py
```

- 依赖：宿主 Python `playwright` 与本机 Chrome/Edge；截图目录 `logs/t7_screenshots/`、`logs/acceptance/` 均为本地忽略目录。
- 演示前可先确认 7 容器健康：`docker ps --filter "name=fin-" --format "{{.Names}} | {{.Status}}"`。

## 4. v1.1.0-real 真实 Kaggle 数据源截图清单（2026-12-29 本地生成）

> 以下 6 张截图由 `scripts/v1_1_e2e.py` 经 `http://127.0.0.1:8081` 实测生成，展示真实切片批次 `KAGGLE-20261229-HC50K` 的「实测 / KAGGLE_HOME_CREDIT」标签；文件位于本地 `logs/acceptance/`，被 `.gitignore` 忽略不入库，可随时重放生成。

| 场景 | 文件 | 字节数 | 说明 |
| --- | --- | ---: | --- |
| v1.1 E2E 总览 | `logs/acceptance/v1_1_e2e_01_overview.png` | 195,264 | 全局横幅「实测 / KAGGLE_HOME_CREDIT」、12 指标卡（50,000 / 8.052%） |
| v1.1 E2E 分群 | `logs/acceptance/v1_1_e2e_02_segments.png` | 170,452 | 4 维 17 桶、EDUCATION 筛选 4 桶 |
| v1.1 E2E 治理 | `logs/acceptance/v1_1_e2e_03_governance.png` | 836,410 | 24 条规则、`GOV-SEC-004=CLOSED`、血缘 |
| v1.1 E2E 画像 | `logs/acceptance/v1_1_e2e_04_profile.png` | 161,435 | 真实脱敏 Key `8c6003b5...fafaf1` 点查 21 字段 |
| v1.1 E2E Text2SQL 正向 | `logs/acceptance/v1_1_e2e_05_text2sql.png` | 163,212 | 模板降级 `NO_API_KEY`、实算 1 行、实测标签 |
| v1.1 E2E 拦截 | `logs/acceptance/v1_1_e2e_06_text2sql_blocked.png` | 108,002 | 422 安全拦截卡片，无 SQL 结果块 |

- `logs/acceptance/v1_1_e2e.json` 与 `logs/v1_1_real_acceptance.json` 记录检查结果；重放命令：`python scripts/v1_1_e2e.py`。
- 当前同样未提交 `.gif` 动图；演示时按 5 分钟脚本现场操作或在本地合成后保存在仓库外。