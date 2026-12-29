<script setup>
import { onMounted, ref } from 'vue'
import { apiGet } from './api.js'
import OverviewView from './components/OverviewView.vue'
import SegmentView from './components/SegmentView.vue'
import ReconView from './components/ReconView.vue'
import GovernanceView from './components/GovernanceView.vue'
import ProfileView from './components/ProfileView.vue'
import Text2SqlView from './components/Text2SqlView.vue'

const TABS = [
  { id: 'overview', label: '组合风控总览', comp: OverviewView },
  { id: 'segments', label: '客群分群', comp: SegmentView },
  { id: 'recon', label: '跨源对账', comp: ReconView },
  { id: 'governance', label: '治理质量与血缘', comp: GovernanceView },
  { id: 'profile', label: '客户画像点查', comp: ProfileView },
  { id: 'text2sql', label: 'Text2SQL 控制台', comp: Text2SqlView },
]

const active = ref('overview')
const health = ref(null)
const healthError = ref(null)

async function loadHealth() {
  const res = await apiGet('/api/health')
  if (res.ok && res.data) {
    health.value = res.data
    healthError.value = null
  } else {
    healthError.value = res.error || '健康检查失败'
  }
}

onMounted(loadHealth)
</script>

<template>
  <div class="app-shell">
    <header class="topbar">
      <div>
        <h1 class="brand-title">FinRisk 风控与治理驾驶舱</h1>
        <div class="brand-sub">FinRisk-BigData-Platform · Vue3 + Nginx · T7</div>
      </div>
      <div class="global-banner" data-testid="global-banner">
        <span>全局数据口径</span>
        <span class="badge" :class="health?.evidence_label === '实测' ? 'badge-ok' : 'badge-warn'" data-testid="global-evidence-label">数据标签：{{ health?.evidence_label || '—' }}</span>
        <span class="badge badge-muted">数据来源：<span class="mono" data-testid="global-data-origin">{{ health?.data_origin || '—' }}</span></span>
        <span v-if="health" class="badge badge-info" data-testid="global-llm-mode">LLM 模式：{{ health?.fallback_flags?.llm_mode }}</span>
        <span v-if="health?.degraded" class="badge badge-danger" data-testid="global-degraded">
          降级运行：{{ (health?.degraded_components || []).join(', ') }}
        </span>
        <span v-if="healthError" class="badge badge-danger" data-testid="global-health-error">{{ healthError }}</span>
      </div>
    </header>

    <nav class="tabs" role="tablist" aria-label="驾驶舱视图">
      <button
        v-for="t in TABS"
        :key="t.id"
        type="button"
        role="tab"
        class="tab-btn"
        :class="{ active: active === t.id }"
        :aria-selected="active === t.id"
        :data-testid="`tab-${t.id}`"
        @click="active = t.id"
      >{{ t.label }}</button>
    </nav>

    <main class="content">
      <template v-for="t in TABS" :key="t.id">
        <component :is="t.comp" v-if="active === t.id" />
      </template>
    </main>

    <footer class="footer">
      所有页面数据均来自同源 <span class="mono">/api/v1/*</span> 实时接口（经 Nginx 反代至 fin-api:8000），无 Mock、无硬编码业务数值。
      数据来源 <span class="mono">{{ health?.data_origin || '—' }}</span>，证据标签「{{ health?.evidence_label || '—' }}」<template v-if="health?.evidence_label === '实测'">：基于 Kaggle Home Credit Default Risk 真实公开数据按 SK_ID_CURR 确定性切片（纯核心 4 表，无渠道事件扩展），仍受单机伪分布式边界约束。</template><template v-else>，不代表真实银行生产数据。</template>
    </footer>
  </div>
</template>