<script setup>
import { computed, ref } from 'vue'
import { apiGet } from '../api.js'
import { formatDateTime, isBlank } from '../format.js'
import { PROFILE_FIELD_ORDER, profileFieldLabel } from '../profileLabels.js'
import StatusBadges from './StatusBadges.vue'

const keyInput = ref('')
const loading = ref(false)
const result = ref(null) // { status, data, error }

async function query() {
  const key = keyInput.value.trim()
  if (!key) {
    result.value = { status: 422, data: { status: 'REJECTED_INPUT', guard_status: 'REJECTED_INPUT', message: '请输入脱敏客户 Key（sha256 十六进制串）' }, error: '请输入客户 Key' }
    return
  }
  loading.value = true
  result.value = null
  const res = await apiGet(`/api/v1/customers/${encodeURIComponent(key)}/profile`)
  loading.value = false
  result.value = { status: res.status, data: res.data, error: res.error }
}

const d = computed(() => (result.value && result.value.data) || {})
const status = computed(() => (result.value ? result.value.status : 0))
const profileFields = computed(() => {
  const p = d.value.profile || {}
  const keys = PROFILE_FIELD_ORDER.filter((k) => Object.prototype.hasOwnProperty.call(p, k))
  Object.keys(p).forEach((k) => { if (!keys.includes(k)) keys.push(k) })
  return keys.map((k) => ({ key: k, label: profileFieldLabel(k), value: p[k] }))
})
</script>

<template>
  <section data-testid="view-profile">
    <div class="view-head">
      <h1 class="view-title">HBase 客户画像点查</h1>
      <span class="muted small">数据源：GET /api/v1/customers/{sk_id_curr}/profile（HBase REST 点查，旁路降级）</span>
    </div>

    <div class="panel">
      <form class="form-row" @submit.prevent="query">
        <div class="grow">
          <input
            v-model="keyInput"
            type="text"
            name="sk_id_curr"
            data-testid="profile-key-input"
            placeholder="输入脱敏客户 Key（如 64 位 sha256 十六进制串）"
            autocomplete="off"
            spellcheck="false"
          />
          <div class="muted small" style="margin-top: 6px">
            仅允许字母、数字、下划线、连字符（长度 1–64）；服务端会返回 404 未命中 / 422 非法 Key / 503 HBase 降级。
          </div>
        </div>
        <button type="submit" class="btn primary" data-testid="profile-submit" :disabled="loading">
          {{ loading ? '查询中…' : '点查画像' }}
        </button>
      </form>
    </div>

    <div v-if="loading" class="panel" data-testid="profile-loading">正在点查 HBase 画像…</div>

    <div v-else-if="result" class="panel" data-testid="profile-result" :data-status="status">
      <!-- 200 OK -->
      <template v-if="status === 200">
        <div class="view-head">
          <h2 style="margin: 0">画像结果 · <span class="mono">{{ d.sk_id_curr }}</span></h2>
          <StatusBadges
            :label="d.evidence_label"
            :origin="d.data_origin"
            :as-of="d.as_of_ts"
            :stat-date="d.stat_date"
          />
        </div>
        <div class="alert alert-ok" data-testid="profile-ok-summary">
          命中 21 字段画像：fields_present={{ d.fields_present }} / fields_expected={{ d.fields_expected }}
          · 来源 source={{ d.source }} · 表 <span class="mono">{{ d.table }}</span>
          · 延迟 latency_ms={{ d.latency_ms }}
        </div>
        <div class="kv-grid" data-testid="profile-meta">
          <div class="kv-item"><div class="kv-k">sk_id_curr（脱敏 Key）</div><div class="kv-v mono">{{ d.sk_id_curr }}</div></div>
          <div class="kv-item"><div class="kv-k">salt_bucket</div><div class="kv-v">{{ d.salt_bucket }}</div></div>
          <div class="kv-item"><div class="kv-k">rowkey</div><div class="kv-v mono" data-testid="profile-rowkey">{{ d.rowkey }}</div></div>
          <div class="kv-item"><div class="kv-k">batch_id</div><div class="kv-v mono">{{ d.batch_id }}</div></div>
          <div class="kv-item"><div class="kv-k">fetched_at</div><div class="kv-v mono">{{ formatDateTime(d.fetched_at) }}</div></div>
          <div class="kv-item"><div class="kv-k">数据截止 as_of_ts</div><div class="kv-v">{{ d.as_of_ts }}（stat_date={{ d.stat_date }}）</div></div>
        </div>
        <h3 style="margin-top: 16px">21 个特征字段（{{ profileFields.length }}）</h3>
        <div class="profile-grid" data-testid="profile-fields">
          <div
            v-for="f in profileFields"
            :key="f.key"
            class="profile-field"
            data-testid="profile-field"
            :data-field="f.key"
          >
            <div class="k">{{ f.label }}</div>
            <div class="f">{{ f.key }}</div>
            <div class="v">{{ isBlank(f.value) ? '—' : f.value }}</div>
          </div>
        </div>
      </template>

      <!-- 404 -->
      <template v-else-if="status === 404">
        <div class="alert alert-warn" data-testid="profile-error-404">
          <b>404 · 画像不存在</b>：HBase 点查未命中（fallback_reason={{ d.fallback_reason || 'PROFILE_NOT_FOUND' }}）。
          <div style="margin-top: 6px">{{ d.message }}</div>
          <div class="small" style="margin-top: 6px">
            查询 Key=<span class="mono">{{ d.sk_id_curr }}</span> · salt_bucket={{ d.salt_bucket }} · 表 <span class="mono">{{ d.table }}</span>
          </div>
        </div>
        <StatusBadges :label="d.evidence_label" :origin="d.data_origin" :as-of="d.as_of_ts" />
      </template>

      <!-- 422 -->
      <template v-else-if="status === 422">
        <div class="alert alert-danger" data-testid="profile-error-422">
          <b>422 · 请求参数被拒绝</b>：{{ d.message || result.error }}
          <div class="small" style="margin-top: 6px">
            guard_status={{ d.guard_status || 'REJECTED_INPUT' }} · Key 仅允许字母、数字、下划线、连字符，长度 1–64。
          </div>
        </div>
        <StatusBadges v-if="d.evidence_label" :label="d.evidence_label" :origin="d.data_origin" :as-of="d.as_of_ts" />
      </template>

      <!-- 503 -->
      <template v-else-if="status === 503">
        <div class="alert alert-warn" data-testid="profile-degraded-503">
          <b>503 · HBase 暂不可用，画像查询已旁路降级</b>（fallback_reason={{ d.fallback_reason || 'HBASE_UNAVAILABLE' }}）。
          <div style="margin-top: 6px">{{ d.message || '客户画像旁路降级；组合指标、对账与治理 REST 接口不受影响。' }}</div>
          <div class="small" style="margin-top: 6px">主链路（risk_mart）仍然可用，本面板不展示未确认的画像数据。</div>
        </div>
        <StatusBadges v-if="d.evidence_label" :label="d.evidence_label" :origin="d.data_origin" :as-of="d.as_of_ts" />
      </template>

      <!-- network / other -->
      <template v-else>
        <div class="alert alert-danger" data-testid="profile-error-other">
          <b>查询失败</b>（HTTP {{ status }}）：{{ d.message || result.error || '未知错误' }}
        </div>
      </template>
    </div>
  </section>
</template>