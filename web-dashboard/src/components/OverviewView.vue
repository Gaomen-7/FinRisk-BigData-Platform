<script setup>
import { computed, onMounted, ref } from 'vue'
import { apiGet } from '../api.js'
import { formatAmount, formatInt, formatMetricUnit, formatMetricValue, formatRatio, isRatioMetric } from '../format.js'
import StatusBadges from './StatusBadges.vue'
import BarChart from './BarChart.vue'

const loading = ref(false)
const error = ref(null)
const data = ref(null)

async function load() {
  loading.value = true
  error.value = null
  const res = await apiGet('/api/v1/overview')
  loading.value = false
  if (res.ok && res.data) {
    data.value = res.data
  } else {
    error.value = res.error || '加载失败'
  }
}

onMounted(load)

const ratioItems = computed(() => {
  if (!data.value || !data.value.metrics) return []
  return data.value.metrics
    .filter((m) => isRatioMetric(m))
    .map((m) => ({
      label: `${m.metric_id} ${m.name}`,
      value: Number(m.value) * 100,
      raw: Number(m.value),
      display: formatMetricValue(m),
    }))
})

const facts = computed(() => {
  const r = (data.value && data.value.row) || {}
  return [
    { k: '申请客户数 apply_cnt', v: formatInt(r.apply_cnt) },
    { k: '目标违约客户数 default_cnt', v: formatInt(r.default_cnt) },
    { k: '征信覆盖客户数 bureau_covered_cnt', v: formatInt(r.bureau_covered_cnt) },
    { k: '到期分期笔数 due_instalment_cnt', v: formatInt(r.due_instalment_cnt) },
    { k: '历史申请笔数 prev_app_cnt', v: formatInt(r.prev_app_cnt) },
    { k: '户均授信额度 avg_credit_amt', v: `${formatAmount(r.avg_credit_amt)} 元` },
    { k: '目标违约率 default_rate', v: formatRatio(r.default_rate) },
    { k: '跨源对账差异率 recon_diff_rate', v: formatRatio(r.recon_diff_rate) },
  ]
})
</script>

<template>
  <section data-testid="view-overview">
    <div class="view-head">
      <h1 class="view-title">组合风控总览</h1>
      <span class="muted small">数据源：GET /api/v1/overview（真实接口，无 Mock）</span>
    </div>

    <div v-if="loading" class="panel" data-testid="overview-loading">正在加载组合指标…</div>
    <div v-else-if="error" class="alert alert-danger" data-testid="overview-error">
      组合指标加载失败：{{ error }}
      <button class="btn" style="margin-left: 10px" data-testid="overview-retry" @click="load">重试</button>
    </div>

    <template v-else-if="data">
      <div class="panel">
        <div class="view-head" style="margin-bottom: 8px">
          <StatusBadges
            :label="data.evidence_label"
            :origin="data.data_origin"
            :as-of="data.as_of_ts"
            :stale="!!data.stale"
            :stat-date="data.stat_date"
          />
          <span class="badge badge-muted mono">api {{ data.version }}</span>
        </div>
        <div
          class="alert"
          :class="data.quality_banner && data.quality_banner.quality_status === 'PASS' ? 'alert-ok' : 'alert-danger'"
          data-testid="overview-quality-banner"
        >
          质量门禁：<b>{{ data.quality_banner?.quality_status }}</b>
          · 批次 <span class="mono">{{ data.quality_banner?.batch_id }}</span>
          <template v-if="data.quality_banner && data.quality_banner.degraded">
            · <b>降级提示：质量门禁存在失败规则</b>
            <span v-for="rid in data.quality_banner.failed_rule_ids || []" :key="rid" class="chip">{{ rid }}</span>
          </template>
          <template v-if="data.stale">
            · <b>历史快照（stale=true）</b>
          </template>
        </div>
      </div>

      <div class="panel">
        <h2>12 项核心指标</h2>
        <div class="metric-grid" data-testid="metric-grid">
          <div
            v-for="m in data.metrics"
            :key="m.metric_id"
            class="metric-card"
            data-testid="metric-card"
            :data-metric-code="m.code"
            :data-metric-id="m.metric_id"
          >
            <div class="metric-top">
              <span class="metric-id">{{ m.metric_id }}</span>
              <span class="muted small">{{ m.table?.split('.')?.slice(-1)[0] }}</span>
            </div>
            <div class="metric-name">{{ m.name }}</div>
            <div class="metric-value" data-testid="metric-value">{{ formatMetricValue(m) }}</div>
            <div class="metric-unit">{{ formatMetricUnit(m) }} · {{ m.value_type }}</div>
          </div>
        </div>
      </div>

      <div class="two-col">
        <div class="panel">
          <h2>比率类指标分布</h2>
          <p class="muted small" style="margin-top: 0">
            8 项比率指标的后端实算值（条宽按当前 8 项中的最大值相对缩放）。
          </p>
          <BarChart :items="ratioItems" testid="ratio-chart" />
        </div>
        <div class="panel">
          <h2>口径与覆盖事实</h2>
          <div class="kv-grid" data-testid="overview-facts">
            <div v-for="f in facts" :key="f.k" class="kv-item">
              <div class="kv-k">{{ f.k }}</div>
              <div class="kv-v">{{ f.v }}</div>
            </div>
          </div>
          <div class="alert alert-info small" data-testid="no-trend-note" style="margin-top: 12px">
            时间趋势 / 环比：当前 <span class="mono">risk_mart</span> 仅发布单期快照
            （stat_date={{ data.stat_date }}），后端未提供历史分区，页面不展示任何推测或模拟的趋势。
          </div>
        </div>
      </div>
    </template>
  </section>
</template>