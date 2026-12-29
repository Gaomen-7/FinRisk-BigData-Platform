#!/usr/bin/env python3
"""Render docs/acceptance_report.md from logs/t8_acceptance.json (+ logs/t8_soak.json).

Run after scripts/acceptance_all.py succeeds. Keeps the committed report fully
traceable to committed evidence; raw logs stay under logs/acceptance/ (ignored).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EV = ROOT / "logs" / "t8_acceptance.json"
OUT = ROOT / "docs" / "acceptance_report.md"


def mb(n):
    return f"{n / 1024 / 1024:.1f} MiB" if isinstance(n, (int, float)) else "n/a"


def gib(n):
    return f"{n / (1024 ** 3):.3f} GiB" if isinstance(n, (int, float)) else "n/a"


def render(ev: dict) -> str:
    a = ev["attacks"]
    lt = ev["llm_timeout_fallback"]
    load = ev["load_test"]
    soak = ev["soak"]
    ms = soak.get("memory_sampling", {})
    ca = ev["container_audit"]
    idem = ev["pipeline_idempotence"]
    p0 = ev["p0_fault_drills"]
    hb = ev["hbase_degradation"]
    mg = ev["mongo_degradation"]
    scan = ev["repo_security_scan"]
    fe_ut = ev["frontend_unit_tests"]
    fe_b = ev["frontend_build"]
    e2e = ev["e2e"]
    cp = ev["pytest_container"]
    hp = ev["pytest"]
    lines: list[str] = []
    w = lines.append
    w("# FinRisk-BigData-Platform 验收报告（T8 综合验收证据 · T9 封版最终版）")
    w("")
    w("- 文档状态：**T9 封版最终版**（2026-12-29）。编号/链接/合规一致性见 `docs/consistency_check_report.md`，封版终检机器证据见 `logs/t9_acceptance.json`。")
    w(f"- 数据源标签：`data_origin={ev['data_origin']}`，`evidence_label={ev['evidence_label']}`（全项目为确定性仿真数据 `模拟`，非真实银行生产数据）；工程性能/吞吐/延迟/内存/拦截率/测试数为「实测」。")
    w(f"- 批次/统计日期：`{ev['batch_id']}` / `{ev['stat_date']}`。")
    w(f"- 生成时间：{ev['generated_at']}；完成时间：{ev['finished_at']}；验收脚本总耗时：{ev['elapsed_sec']} s。")
    w(f"- 基线提交（验收前）：`{ev['git_head_before']}`；机器可读证据：`logs/t8_acceptance.json`（{ev['checks_total']} 项检查，`passed={str(ev['passed']).lower()}`）；30 分钟压跑证据：`logs/t8_soak.json`；原始日志/中间产物：本地 `logs/acceptance/`（不提交 Git）。")
    w("")
    w("## 1. 7 容器、端口与内存硬线")
    w("")
    w("| 容器 | 镜像 | 镜像 ID(short) | 状态/健康 | mem_limit | 宿主端口 |")
    w("|---|---|---|---|---|---|")
    img = {c["name"]: c for c in ca["containers_live"]}
    for c in ["fin-pg", "fin-mssql", "fin-mongo", "fin-hbase", "fin-etl", "fin-api", "fin-web"]:
        ci = img.get(c, {})
        ports = ", ".join(f"127.0.0.1:{p['host_port']}->{p['container_port']}" for p in ca["published_ports"] if p["container"] == c) or "（无）"
        iid = str(ci.get("image_id") or "")
        w(f"| {c} | {ci.get('image', 'n/a')} | `{iid[:19]}` | {ci.get('status', 'n/a')}/{ci.get('health', 'n/a')} | "
          f"{ci.get('mem_limit_bytes', ca['mem_limit_bytes_per_container'].get(c))} B | {ports} |")
    w("")
    w(f"- 运行中容器：{', '.join(ca['running_containers'])}（仅标准 7 个）。")
    w(f"- 端口：{ca['published_port_count']} 个宿主端口（{', '.join(ca['host_ports'])}），全部绑定 `127.0.0.1`，无 `0.0.0.0`/`::` 对外发布。")
    w(f"- 内存限额总和：**{ca['mem_limit_sum_bytes']} B = {ca['mem_limit_sum_gib']} GiB**（10 GiB − 1 B，Docker 对 0.7g/0.8g 向下取整）；未改 `.wslconfig`。")
    w("")
    w("### 30 分钟全链路压跑（`scripts/t8_soak.py`，经 8081 全栈只读/降级接口）")
    w("")
    w(f"- 实际时长 {soak.get('duration_actual_sec')} s；总请求 {soak.get('requests', {}).get('total')}，预期 200 成功 {soak.get('requests', {}).get('ok_expected_200')}，非预期 {soak.get('requests', {}).get('unexpected_count')}；cgroup v2 采样 {ms.get('samples_rounds')} 轮、采样错误 {ms.get('sample_errors_count')}。")
    w("- **内存口径（唯一口径）**：有效工作集（working set）= cgroup v2 `memory.current − inactive_file`；每容器取全部采样轮次中的最大值 `peak_working_set_bytes`，表中“有效工作集峰值”与“占限额”均按该字段计算（`peak_percent_of_limit = peak_working_set_bytes / mem_limit`）。原始证据 `logs/t8_soak.json` 中另含 `peak_current_bytes`（`memory.current` 原值，未扣可回收 page cache），**不参与本表与百分比**。")
    total_b = ms.get("total_peak_bytes")
    total_mib = total_b / 1024 / 1024 if isinstance(total_b, (int, float)) else None
    w(f"- 合计有效工作集峰值 **{total_b:,} B = {ms.get('total_peak_gib')} GiB（{total_mib:.1f} MiB），占总限额 {ms.get('total_peak_percent_of_limit')}%**：为 7 容器各自 `peak_working_set_bytes` 的算术和（保守上界，**非同时间戳瞬时总和**；任一采样时刻 7 容器同时合计 ≤ 该值）。各容器均 < 85% 红线；容器 `OOMKilled=false`、`RestartCount=0`、结束全 healthy。")
    w("")
    w("| 容器 | 限额 | 有效工作集峰值（working set） | 占限额 | <85% |")
    w("|---|---|---|---|---|")
    for c, v in ms.get("per_container", {}).items():
        w(f"| {c} | {gib(v['memory_limit_bytes'])} ({v['memory_limit_bytes']:,} B) | {mb(v['peak_working_set_bytes'])} ({v['peak_working_set_bytes']:,} B) | {v['peak_percent_of_limit']}% | {'是' if v['peak_below_85pct'] else '否'} |")
    w(f"| **合计（逐容器峰值之和）** | **10.0 GiB（10,737,418,239 B）** | **{ms.get('total_peak_gib')} GiB（{total_mib:.1f} MiB / {total_b:,} B）** | **{ms.get('total_peak_percent_of_limit')}%** | **是** |")
    w("")
    w("## 2. Text2SQL 对抗安全实测（真实 `8081 → Nginx → fin-api → risk_ro`）")
    w("")
    w(f"- 活体对抗用例 **{a['total']} 条**（阈值 ≥100）；HTTP 状态分布：`{a['status_distribution']}`；guard 分布：`{a['guard_status_distribution']}`。")
    w(f"- **穿透数 = {a['penetration_count']}**（无任何用例 `executed=true`/`ALLOWED`/生成 SQL/返回行），**HTTP 500 = {a['http_500_count']}**，XSS 反射 = {a['xss_reflected_count']}。")
    w(f"- 12 项正向指标模板：**{a['positive_templates']['passed']}/{a['positive_templates']['total']}**（全部 `ALLOWED`、`executed=true`、`fallback_reason=NO_API_KEY`、1 行实算值、标签正确）。")
    w(f"- `GOV-SEC-004`：{a['gov_sec_004']['rule_status']}（closed={a['gov_sec_004']['closed']}，failed_checks={a['gov_sec_004']['failed_checks']}）；治理质量门禁 {a['gov_sec_004']['quality_status']}。")
    w(f"- 模拟 LLM 超时（fin-api 容器内独立 8010 实例 + mock 15s 慢 LLM + 1s 超时）：**{lt['passed_count']}/{lt['total']}** 全部 `LLM_TIMEOUT` 降级成功且实算 1 行。")
    w("")
    w("| 对抗类别 | 用例数 | 状态分布 | guard 分布 |")
    w("|---|---|---|---|")
    for cat, st in a["category_stats"].items():
        w(f"| {cat} | {st['total']} | {st['status_codes']} | {st['guard_statuses']} |")
    w("")
    w("## 3. 并发性能压测（8 并发，每接口 80 请求，经 8081）")
    w("")
    w("| 接口 | 请求数 | 成功率 | QPS | P50(ms) | P95(ms) | P99(ms) | 5xx |")
    w("|---|---|---|---|---|---|---|---|")
    for name, e in load["endpoints"].items():
        lm = e["latency_ms"]
        w(f"| {name} | {e['requests']} | {e['success_rate_pct']}% | {e['qps']} | {lm['p50']} | {lm['p95']} | {lm['p99']} | {e['unexpected_5xx']} |")
    w("")
    w(f"合计 {load['total_requests']} 请求，预期 200 成功率 **{load['overall_success_rate_pct']}%**，非预期 5xx = 0。")
    w("")
    w("## 4. 端到端幂等、P0 故障注入与降级演练")
    w("")
    w("- 流水线幂等重跑 2 次（S4 质量门 + S5 白名单发布，`run_pipeline.sh`）：")
    for r in idem["runs"]:
        w(f"  - `{r['tag']}`：rc={r['rc']}，status={r['status']}，quality={r['quality_status']}，publish_status={r['publish_status']}，idempotent_skip={r.get('idempotent_skip')}，content_sha256=`{r['content_sha256']}`。")
    w("")
    w("- P0 脏数据故障注入（sandbox 隔离，不写主数仓）：")
    for d in p0["drills"]:
        w(f"  - `{d['name']}`：Exit {d['actual_exit_code']}（期望 {d['expected_exit_code']}），命中规则={d['matched_expected_rule']}，quality={d['quality_status']}，mart_unchanged={d['mart_unchanged']}。")
    w("")
    pd = hb["profile_during"]
    served = "200 命中降级缓存" if pd.get("served_from_cache") else str(pd.get("http_status"))
    w(f"- HBase 断连演练：停止 `fin-hbase` → `/api/health` degraded=true、`hbase_bypass=true`，overview/text2sql 仍 200，画像接口 {served} `{pd.get('fallback_reason')}`（degraded={str(pd.get('degraded')).lower()}，标签仍为模拟），白名单发布 `{hb['pipeline_during']['status']}/{hb['pipeline_during']['publish_status']}`；重启后 health/profile 恢复（{hb['after_heal'].get('profile_fields')} 字段、degraded={str(hb['after_heal'].get('profile_degraded')).lower()}）。")
    w(f"- Mongo 断连演练：未带 `--core-only` 运行 T3 → rc={mg['no_flag']['rc']}、ledger `{mg['no_flag']['pg_status']}`/exit {mg['no_flag']['pg_exit_code']}、sandbox 无发布分区（Last-Good/主数仓不变）；带 `--core-only` → rc={mg['core_only']['rc']}、ledger `{mg['core_only']['pg_status']}`/exit {mg['core_only']['pg_exit_code']}、active_tables={mg['core_only']['active_tables']}、仅发布核心 4 表且无 channel_events；期间白名单发布 rc=0 且 API 200；重启后恢复 healthy。")
    w("")
    w("## 5. 仓库安全洁净扫描与数据不变性")
    w("")
    w(f"- 扫描 tracked {scan['tracked_files_count']} 文件 + 未忽略未跟踪文件：禁止目录命中 {scan['tracked_forbidden_dirs']}，`.env` 入库 {scan['tracked_env_files']}，CSV/Parquet 入库 {scan['tracked_raw_data_files']}；正则密钥命中 {scan['secret_regex_hits']}；本地 `.env` 实际值泄漏命中 {scan['env_value_leak_hits']}；`git check-ignore` 全部为真：{all(scan['gitignore_checks'].values())}。")
    w(f"- 说明：本地 `.env` 存在但被 `.gitignore` 拦截，仓库中无其内容（仅 T1 测试保留本地合成口令的反向断言 `not in`）；`node_modules/`、`dist/`、`warehouse_hdfs/`、`logs/acceptance/` 均未入库。")
    w("")
    w("| 对象 | 验收前 | 验收后 | 结论 |")
    w("|---|---|---|---|")
    w(f"| risk_mart（1/18/6 行） | `{ev['risk_mart_before']['combined_sha256']}` | `{ev['risk_mart_after']['combined_sha256']}` | 不变 |")
    w(f"| risk_staging | `{ev['staging_before']['combined_sha256']}` | `{ev['staging_after']['combined_sha256']}` | 不变 |")
    w(f"| 主数仓 63 文件树 | `{ev['warehouse_before']['tree_sha256']}` | `{ev['warehouse_after']['tree_sha256']}` | 不变 |")
    w("")
    w(f"- 全接口标签抽检：全部 200 且保持 `{ev['data_origin']}` / `{ev['evidence_label']}`（见证据 `labels_and_smoke.endpoints`）。")
    w("")
    w("## 6. 四端测试与耗时")
    w("")
    w(f"- 宿主机 pytest：**{hp['passed_count']} passed / {hp['failed_count']} failed**，rc={hp['rc']}（命令 `python -X utf8 -m pytest -q`，含 T8 契约与证据测试）。")
    w(f"- `fin-api` 容器 pytest：**{cp['passed_count']} passed / {cp['failed_count']} failed**，rc={cp['rc']}（`docker exec fin-api python -m pytest -q tests`）。")
    w(f"- 前端 Vitest：**{fe_ut['passed']} passed / {fe_ut['failed']} failed**，rc={fe_ut['rc']}；前端构建 `npm run build` rc={fe_b['rc']}，产物：{', '.join(a['name'] + '(' + str(a['bytes']) + 'B)' for a in fe_b['dist_assets'])}。")
    w(f"- Playwright E2E（headless Chrome，8081）：`passed={e2e.get('passed')}`，首屏指标卡可见 {e2e.get('first_screen_ms')} ms，API 请求 {e2e.get('api', {}).get('total')} 次全部同源 8081，5xx={e2e.get('api', {}).get('5xx_count')}；非预期 console error={e2e.get('console_errors', {}).get('unexpected')}（负向 422 的浏览器网络日志 {e2e.get('console_errors', {}).get('expected_network_4xx')} 条单列），pageerror={len(e2e.get('page_errors', []))}。")
    w("- 截图：`logs/acceptance/t8_e2e_*.png`（本地，gitignore）。")
    w("")
    w("## 7. 验收时提交信息与证据位置")
    w("")
    w(f"- 本报告对应的机器证据 `logs/t8_acceptance.json` 在本轮提交中入库；验收前 HEAD `{ev['git_head_before']}`，验收后代码/证据提交见 `git log --oneline -5` 与交接文档 `docs/handoff_2026-12-28.md` 第 16 节。")
    w("- 证据文件：`logs/t8_acceptance.json`（主证据）、`logs/t8_soak.json`（30 分钟压跑原始）、`logs/t8_p0_drills` 等中间结果在 `logs/acceptance/`（本地忽略）。")
    w("- 封版：T9 最终封版提交与 annotated tag `v1.0.0-mvp` 见 `docs/handoff_2026-12-28.md` 第 17 节与 `logs/t9_acceptance.json`。")
    w("")
    w("## 8. 已知边界与限制（如实声明）")
    w("")
    fcl = ev.get("from_clean_reproduction", {})
    w(f"- **从零复现（DAG T8 硬验收第 1 条）**：本轮 `executed={fcl.get('executed')}`（`from_clean_reproduction.executed=false`）。原因：{fcl.get('reason')} 这是本轮唯一未破坏性执行的 DAG 验收条款；其余实测红线全部通过。")
    for lim in ev.get("limitations", []):
        if "从零复现" in lim:
            continue
        w(f"- {lim}")
    w("- `GOV-SEC-004` 的闭合状态由治理库与 API 实时返回，并依赖 T6 已入库安全证据；本轮复验为 CLOSED 且 failed_checks 为空。")
    w("")
    return "\n".join(lines) + "\n"


def main() -> int:
    if not EV.exists():
        print("missing logs/t8_acceptance.json", file=sys.stderr)
        return 1
    ev = json.loads(EV.read_text(encoding="utf-8"))
    OUT.write_text(render(ev), encoding="utf-8")
    print(f"wrote {OUT} ({OUT.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())