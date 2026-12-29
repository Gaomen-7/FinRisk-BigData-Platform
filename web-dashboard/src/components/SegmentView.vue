<script setup>
import { computed, onMounted, ref } from 'vue'
import { apiGet, buildQuery } from '../api.js'
import { formatAmount, formatInt, formatRatio } from '../format.js'
import StatusBadges from './StatusBadges.vue'
import BarChart from './BarChart.vue'

const loading = ref(false)
const error = ref(null)
const data = ref(null)
const activeType = ref(null)
const availableTypes = ref([])
const controlledValues = ref({})

async function load(segmentType) {
  loading.value = true
  error.value = null
  const res = await apiGet(`/api/v1/segments${buildQuery({ segment_type: segmentType })}`)
  loading.value = false
  if (res.ok && res.data) {
    data.value = res.data
    if (Array.isArray(res.data.available_segment_types)) availableTypes.value = res.data.available_segment_types
    if (res.data.controlled_segment_values) controlledValues.value = res.data.controlled_segment_values
  } else {
    error.value = res.error || '加载失败'
  }
}

function selectType(t) {
  activeType.value = t
  load(t)
}

onMounted(() => load(null))

const rows = computed(() => (data.value && Array.isArray(data.value.rows) ? data.value.rows : []))

const chartItems = computed(() =>
  rows.value.map((r) => ({
    label: `${r.segment_type} · ${r.segment_value}`,
    value: Number(r.default_rate) * 100,
    raw: Number(r.default_rate),
    display: formatRatio(r.default_rate),
  }))
)

const controlledList = computed(() => {
  if (!activeType.value) return []
  return controlledValues.value[activeType.value] || []
})

const summary = computed(() => (data.value && data.value.summary) || {})
</script>

<template>
  <section data-testid="view-segments">
    <div class="view-head">
      <h1 class="view-title">客群分群风险</h1>
      <span class="muted small">数据源：GET /api/v1/segments（受控 segment_type 白名单）</span>
    </div>

    <div class="panel">
      <div class="filter-row" data-testid="segment-filters">
        <span class="muted small">分群维度：</span>
        <button
          class="btn"
          :class="{ active: activeType === null }"
          data-testid="segment-filter-ALL"
          @click="selectType(null)"
        >全部维度</button>
        <button
          v-for="t in availableTypes"
          :key="t"
          class="btn"
          :class="{ active: activeType === t }"
          :data-testid="`segment-filter-${t}`"
          @click="selectType(t)"
        >{{ t }}</button>
      </div>
      <div v-if="activeType" class="small muted" data-testid="controlled-values">
        受控枚举值（{{ activeType }}）：
        <span v-for="v in controlledList" :key="v" class="chip">{{ v }}</span>
      </div>
    </div>

    <div v-if="loading" class="panel" data-testid="segments-loading">正在加载分群数据…</div>
    <div v-else-if="error" class="alert alert-danger" data-testid="segments-error">
      分群数据加载失败：{{ error }}
      <button class="btn" style="margin-left: 10px" @click="load(activeType)">重试</button>
    </div>

    <template v-else-if="data">
      <div class="panel">
        <StatusBadges
          :label="data.evidence_label"
          :origin="data.data_origin"
          :as-of="data.as_of_ts"
          :stale="!!data.stale"
          :stat-date="data.stat_date"
        />
        <div class="alert alert-ok" data-testid="segment-summary" style="margin-top: 10px">
          当前返回 <b>{{ rows.length }}</b> 个分群桶 · 最小样本量 apply_cnt=<b>{{ summary.min_apply_cnt ?? '—' }}</b>
          · 小样本阈值 ≥{{ summary.small_sample_threshold ?? 50 }}（质量门禁硬约束）
          · 被抑制桶数={{ summary.small_sample_suppressed ?? 0 }}
        </div>
        <p class="muted small" data-testid="segment-note" style="margin-bottom: 0">{{ data.note }}</p>
      </div>

      <div class="panel">
        <h2>分群违约率对比（default_rate）</h2>
        <BarChart v-if="rows.length" :items="chartItems" testid="segment-chart" />
        <div v-else class="alert alert-info" data-testid="segment-empty">当前筛选条件下没有符合样本量要求的分群数据。</div>
      </div>

      <div class="panel">
        <h2>分群明细（{{ rows.length }} 行）</h2>
        <div class="table-wrap">
          <table class="data" data-testid="segment-table">
            <thead>
              <tr>
                <th>维度</th>
                <th>分群值</th>
                <th class="num">apply_cnt</th>
                <th class="num">default_cnt</th>
                <th class="num">default_rate</th>
                <th class="num">avg_credit_amt</th>
                <th class="num">cash_loan_rate</th>
                <th class="num">bureau_overdue_client_rate</th>
                <th class="num">instalment_dpd30_rate</th>
              </tr>
            </thead>
            <tbody>
              <tr
                v-for="(r, idx) in rows"
                :key="idx"
                data-testid="segment-row"
                :data-segment-type="r.segment_type"
                :data-segment-value="r.segment_value"
              >
                <td><span class="chip">{{ r.segment_type }}</span></td>
                <td>{{ r.segment_value }}</td>
                <td class="num">{{ formatInt(r.apply_cnt) }}</td>
                <td class="num">{{ formatInt(r.default_cnt) }}</td>
                <td class="num">{{ formatRatio(r.default_rate) }}</td>
                <td class="num">{{ formatAmount(r.avg_credit_amt) }}</td>
                <td class="num">{{ formatRatio(r.cash_loan_rate) }}</td>
                <td class="num">{{ formatRatio(r.bureau_overdue_client_rate) }}</td>
                <td class="num">{{ formatRatio(r.instalment_dpd30_rate) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <p class="muted small" style="margin-bottom: 0">
          小样本抑制说明：apply_cnt &lt; 50 的分群由后端质量门禁（GOV-SEC-002）阻断/抑制，不会下发到页面；
          METRIC-012 recon_diff_rate 仅用于组合/对账语义，不支持按分群拆分。
        </p>
      </div>
    </template>
  </section>
</template>