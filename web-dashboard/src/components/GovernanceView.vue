<script setup>
import { computed, onMounted, ref } from 'vue'
import { apiGet, buildQuery } from '../api.js'
import { formatDateTime, shortHash, stringifyObserved } from '../format.js'
import StatusBadges from './StatusBadges.vue'

const loading = ref(false)
const error = ref(null)
const status = ref(null)
const quality = ref(null)
const runs = ref(null)
const lineage = ref(null)
const runFilter = ref('all')
const lineageTable = ref('')

async function loadLineage(table) {
  const res = await apiGet(`/api/v1/lineage${buildQuery({ limit: 200, table })}`)
  if (res.ok && res.data) lineage.value = res.data
}

async function load() {
  loading.value = true
  error.value = null
  const [a, b, c, d] = await Promise.all([
    apiGet('/api/v1/governance/status'),
    apiGet('/api/v1/governance/quality?limit=100'),
    apiGet('/api/v1/governance/runs?limit=50&include_drills=true'),
    apiGet('/api/v1/lineage?limit=200'),
  ])
  loading.value = false
  if (a.ok && a.data && b.ok && b.data) {
    status.value = a.data
    quality.value = b.data
    runs.value = c.ok ? c.data : null
    lineage.value = d.ok ? d.data : null
  } else {
    error.value = a.error || b.error || '加载失败'
  }
}

onMounted(load)

const qSummary = computed(() => (status.value && status.value.quality_summary) || {})
const sec004 = computed(() => (status.value && status.value.gov_sec_004) || {})
const qualityRows = computed(() => (quality.value && Array.isArray(quality.value.results) ? quality.value.results : []))
const runSummary = computed(() => (runs.value && runs.value.summary) || {})
const allRunRows = computed(() => (runs.value && Array.isArray(runs.value.runs) ? runs.value.runs : []))
const runRows = computed(() => {
  if (runFilter.value === 'main') return allRunRows.value.filter((r) => !r.is_drill)
  if (runFilter.value === 'drill') return allRunRows.value.filter((r) => r.is_drill)
  return allRunRows.value
})
const lineageTables = computed(() => (lineage.value && Array.isArray(lineage.value.tables) ? lineage.value.tables : []))
const lineageRows = computed(() => (lineage.value && Array.isArray(lineage.value.records) ? lineage.value.records : []))

function onLineageTableChange() {
  loadLineage(lineageTable.value || undefined)
}

const governanceAsOf = computed(() => (quality.value && quality.value.as_of_ts) || null)
</script>

<template>
  <section data-testid="view-governance">
    <div class="view-head">
      <h1 class="view-title">治理质量与血缘</h1>
      <span class="muted small">数据源：/api/v1/governance/status · /quality · /runs · /api/v1/lineage</span>
    </div>

    <div v-if="loading" class="panel" data-testid="gov-loading">正在加载治理质量数据…</div>
    <div v-else-if="error" class="alert alert-danger" data-testid="gov-error">
      治理数据加载失败：{{ error }}
      <button class="btn" style="margin-left: 10px" @click="load">重试</button>
    </div>

    <template v-else-if="status && quality">
      <div class="panel">
        <StatusBadges
          :label="quality.evidence_label"
          :origin="quality.data_origin"
          :as-of="governanceAsOf"
          :stale="!!status.stale"
          stale-reason="历史快照：status 接口 stale=true（治理元数据无 as_of_ts）"
          :stat-date="status.stat_date"
        />
        <div class="metric-grid" style="margin-top: 12px">
          <div class="metric-card" data-testid="gov-quality-status">
            <div class="metric-name">质量门禁 quality_status</div>
            <div class="metric-value">{{ status.quality_status }}</div>
            <div class="metric-unit">批次 {{ status.quality_batch_id }}</div>
          </div>
          <div class="metric-card" data-testid="gov-p0">
            <div class="metric-name">P0 规则通过</div>
            <div class="metric-value">{{ qSummary.p0_passed }} / {{ qSummary.p0_total }}</div>
            <div class="metric-unit">失败 {{ qSummary.p0_failed }} · P1 WARN {{ qSummary.p1_warn }}</div>
          </div>
          <div class="metric-card" data-testid="gov-rule-total">
            <div class="metric-name">规则总数</div>
            <div class="metric-value">{{ qSummary.total_rules }}</div>
            <div class="metric-unit">六维各 4 条</div>
          </div>
          <div class="metric-card" data-testid="gov-sec004">
            <div class="metric-name">GOV-SEC-004 安全闭环</div>
            <div class="metric-value">{{ sec004.status }}</div>
            <div class="metric-unit">closed={{ sec004.closed }} · failed_checks={{ (sec004.failed_checks || []).length }}</div>
          </div>
        </div>
        <p class="muted small" style="margin-bottom: 0">
          治理元数据来自 fin_gov.public：主批次 {{ runSummary.total_main_runs }} 条，演练批次 {{ runSummary.total_drill_runs }} 条；DRILL-* 与主批次隔离展示。
        </p>
      </div>

      <div class="panel">
        <h2>24 条六维质量规则明细（最新批次，返回 {{ qualityRows.length }} 条）</h2>
        <div class="table-wrap">
          <table class="data" data-testid="quality-table">
            <thead>
              <tr>
                <th>rule_id</th>
                <th>维度</th>
                <th>级别</th>
                <th>结果</th>
                <th>阈值 threshold</th>
                <th>观测值 observed_value</th>
                <th>证据哈希</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="r in qualityRows"
                :key="r.result_id"
                data-testid="quality-row"
                :data-rule-id="r.rule_id"
                :class="{ 'row-fail': !r.passed }"
              >
                <td class="mono">{{ r.rule_id }}</td>
                <td>{{ r.dimension }}</td>
                <td>{{ r.severity }}</td>
                <td><span class="badge" :class="r.passed ? 'badge-ok' : 'badge-danger'">{{ r.passed ? 'PASS' : 'FAIL' }}</span></td>
                <td>{{ r.threshold }}</td>
                <td class="mono">{{ stringifyObserved(r.observed_value) }}</td>
                <td class="mono" :title="r.sample_evidence_hash">{{ shortHash(r.sample_evidence_hash, 12) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="panel">
        <h2>治理账本运行记录（主批次 vs DRILL-* 演练）</h2>
        <div class="filter-row">
          <span class="muted small">记录范围：</span>
          <button class="btn" :class="{ active: runFilter === 'all' }" data-testid="runs-filter-all" @click="runFilter = 'all'">全部（已加载 {{ allRunRows.length }}）</button>
          <button class="btn" :class="{ active: runFilter === 'main' }" data-testid="runs-filter-main" @click="runFilter = 'main'">仅主批次</button>
          <button class="btn" :class="{ active: runFilter === 'drill' }" data-testid="runs-filter-drill" @click="runFilter = 'drill'">仅 DRILL 演练</button>
        </div>
        <div class="alert alert-info small" data-testid="runs-summary">
          账本汇总：主批次 <b data-testid="runs-main-total">{{ runSummary.total_main_runs ?? '—' }}</b> 条 ·
          演练批次 <b data-testid="runs-drill-total">{{ runSummary.total_drill_runs ?? '—' }}</b> 条
        </div>
        <div class="table-wrap">
          <table class="data" data-testid="runs-table">
            <thead>
              <tr>
                <th>is_drill</th>
                <th>batch_id</th>
                <th>job_name</th>
                <th>status</th>
                <th class="num">exit_code</th>
                <th>quality_status</th>
                <th>started_at</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="r in runRows"
                :key="r.run_id"
                data-testid="run-row"
                :data-is-drill="r.is_drill ? 'true' : 'false'"
                :class="{ 'row-drill': r.is_drill }"
              >
                <td>
                  <span class="badge" :class="r.is_drill ? 'badge-warn' : 'badge-info'">{{ r.is_drill ? 'DRILL' : '主批次' }}</span>
                </td>
                <td class="mono">{{ r.batch_id }}</td>
                <td>{{ r.job_name }}</td>
                <td>{{ r.status }}</td>
                <td class="num">{{ r.exit_code }}</td>
                <td>{{ r.quality_status || '—' }}</td>
                <td class="mono">{{ formatDateTime(r.started_at) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="panel" v-if="lineage">
        <h2>sqlglot 表级血缘</h2>
        <div class="badges" style="margin-bottom: 10px">
          <span class="badge badge-info">engine={{ lineage.engine }} {{ lineage.engine_version }}</span>
          <span class="badge badge-muted">记录数 record_count={{ lineage.record_count }}</span>
          <span class="badge badge-muted mono">source={{ lineage.source }}</span>
          <span class="badge badge-warn">数据标签：{{ lineage.evidence_label }}</span>
        </div>
        <div class="filter-row">
          <label class="small muted" for="lineage-table-select">按表过滤血缘（调用 GET /api/v1/lineage?table=）</label>
          <select id="lineage-table-select" v-model="lineageTable" data-testid="lineage-table-select" @change="onLineageTableChange" style="background:#0b1220;color:#e2e8f0;border:1px solid #24344f;border-radius:8px;padding:6px 8px">
            <option value="">全部表（{{ lineage.record_count }} 条）</option>
            <option v-for="t in lineageTables" :key="t" :value="t">{{ t }}</option>
          </select>
        </div>
        <div class="table-wrap">
          <table class="data" data-testid="lineage-table">
            <thead>
              <tr>
                <th>sql_name</th>
                <th>stage</th>
                <th>tables_read</th>
                <th>tables_written</th>
                <th class="num">columns</th>
                <th>SQL</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="rec in lineageRows" :key="rec.lineage_id" data-testid="lineage-row">
                <td class="mono">{{ rec.sql_name }}</td>
                <td>{{ rec.stage }}</td>
                <td class="mono">{{ (rec.tables_read || []).join(', ') || '—' }}</td>
                <td class="mono">{{ (rec.tables_written || []).join(', ') || '—' }}</td>
                <td class="num">{{ (rec.columns_referenced || []).length }}</td>
                <td style="min-width: 260px">
                  <details>
                    <summary class="small muted" style="cursor: pointer">查看 SQL</summary>
                    <pre class="sql-block small-sql">{{ rec.source_sql }}</pre>
                  </details>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </template>
  </section>
</template>