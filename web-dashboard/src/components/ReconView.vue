<script setup>
import { computed, onMounted, ref } from 'vue'
import { apiGet } from '../api.js'
import { formatDateTime, formatFixed, formatInt, formatRatio } from '../format.js'
import StatusBadges from './StatusBadges.vue'

const loading = ref(false)
const error = ref(null)
const recon = ref(null)
const runs = ref(null)

async function load() {
  loading.value = true
  error.value = null
  const [a, b] = await Promise.all([
    apiGet('/api/v1/reconciliation'),
    apiGet('/api/v1/governance/runs?limit=10&include_drills=false'),
  ])
  loading.value = false
  if (a.ok && a.data) {
    recon.value = a.data
    runs.value = b.ok ? b.data : null
  } else {
    error.value = a.error || '加载失败'
  }
}

onMounted(load)

const rows = computed(() => (recon.value && Array.isArray(recon.value.rows) ? recon.value.rows : []))
const summary = computed(() => (recon.value && recon.value.summary) || {})
const runRows = computed(() => (runs.value && Array.isArray(runs.value.runs) ? runs.value.runs : []))

function statusClass(s) {
  if (s === 'PASS') return 'badge badge-ok'
  if (s === 'WARN') return 'badge badge-warn'
  return 'badge badge-danger'
}
</script>

<template>
  <section data-testid="view-recon">
    <div class="view-head">
      <h1 class="view-title">跨源对账中心</h1>
      <span class="muted small">数据源：GET /api/v1/reconciliation · GET /api/v1/governance/runs</span>
    </div>

    <div v-if="loading" class="panel" data-testid="recon-loading">正在加载对账结果…</div>
    <div v-else-if="error" class="alert alert-danger" data-testid="recon-error">
      对账结果加载失败：{{ error }}
      <button class="btn" style="margin-left: 10px" @click="load">重试</button>
    </div>

    <template v-else-if="recon">
      <div class="panel">
        <StatusBadges
          :label="recon.evidence_label"
          :origin="recon.data_origin"
          :as-of="recon.as_of_ts"
          :stale="!!recon.stale"
          :stat-date="recon.stat_date"
        />
        <div
          class="alert"
          :class="summary.all_pass ? 'alert-ok' : 'alert-danger'"
          data-testid="recon-summary"
          style="margin-top: 10px"
        >
          对账规则通过：<b>{{ summary.pass_count ?? '—' }} / {{ summary.row_count ?? '—' }}</b>
          · all_pass=<b>{{ summary.all_pass }}</b>
          · recon_diff_rate=<b>{{ formatRatio(summary.recon_diff_rate) }}</b>
          · WARN={{ summary.warn_count ?? 0 }} / FAIL={{ summary.fail_count ?? 0 }}
        </div>
        <p class="muted small" style="margin-bottom: 0">
          差异口径：{{ summary.recon_diff_rule }}
        </p>
      </div>

      <div class="panel">
        <h2>对账明细（{{ rows.length }} 条）</h2>
        <div class="table-wrap">
          <table class="data" data-testid="recon-table">
            <thead>
              <tr>
                <th>链路 source_system</th>
                <th>规则 recon_rule_code</th>
                <th class="num">source_cnt</th>
                <th class="num">target_cnt</th>
                <th class="num">cnt_diff</th>
                <th class="num">source_amt</th>
                <th class="num">target_amt</th>
                <th class="num">amt_diff</th>
                <th>状态</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="(r, idx) in rows"
                :key="idx"
                data-testid="recon-row"
                :data-status="r.recon_status"
                :class="{ 'row-fail': r.recon_status !== 'PASS' }"
              >
                <td><span class="chip">{{ r.source_system }}</span></td>
                <td class="mono">{{ r.recon_rule_code }}</td>
                <td class="num">{{ formatInt(r.source_cnt) }}</td>
                <td class="num">{{ formatInt(r.target_cnt) }}</td>
                <td class="num">{{ formatInt(r.cnt_diff) }}</td>
                <td class="num">{{ formatFixed(r.source_amt, 2) }}</td>
                <td class="num">{{ formatFixed(r.target_amt, 2) }}</td>
                <td class="num">{{ formatFixed(r.amt_diff, 2) }}</td>
                <td><span :class="statusClass(r.recon_status)" data-testid="recon-status">{{ r.recon_status }}</span></td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-if="rows.length && rows.every((r) => r.recon_status === 'PASS')" class="alert alert-ok" data-testid="recon-all-pass">
          全部 {{ rows.length }} 条规则 PASS，生产白名单表未发现跨源数量或金额差异。
        </div>
      </div>

      <div class="panel">
        <h2>关联治理账本 gov_etl_runs（仅主批次，DRILL-* 已排除）</h2>
        <div v-if="runRows.length" class="table-wrap">
          <table class="data" data-testid="recon-runs-table">
            <thead>
              <tr>
                <th>job_name</th>
                <th>batch_id</th>
                <th>status</th>
                <th class="num">exit_code</th>
                <th>quality_status</th>
                <th class="num">rows_written</th>
                <th>finished_at</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="r in runRows" :key="r.run_id" data-testid="recon-run-row">
                <td>{{ r.job_name }}</td>
                <td class="mono">{{ r.batch_id }}</td>
                <td>
                  <span class="badge" :class="r.status === 'SUCCEEDED' ? 'badge-ok' : (r.status === 'FAILED' ? 'badge-danger' : 'badge-warn')">{{ r.status }}</span>
                </td>
                <td class="num">{{ r.exit_code }}</td>
                <td>{{ r.quality_status || '—' }}</td>
                <td class="num">{{ formatInt(r.rows_written) }}</td>
                <td class="mono">{{ formatDateTime(r.finished_at) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <div v-else class="muted small">治理账本暂不可用，对账主表不受影响。</div>
      </div>
    </template>
  </section>
</template>