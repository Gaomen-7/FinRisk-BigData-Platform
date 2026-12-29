<script setup>
import { computed, ref } from 'vue'
import { formatDateTime } from '../format.js'

const props = defineProps({
  label: { type: String, default: null },
  origin: { type: String, default: null },
  asOf: { type: String, default: null },
  stale: { type: Boolean, default: false },
  staleReason: { type: String, default: '' },
  statDate: { type: String, default: null },
})

const staleText = computed(() => {
  if (!props.stale) return ''
  return props.staleReason || '历史快照：后端标记 stale=true，非实时最新结果'
})
</script>

<template>
  <div class="badges" data-testid="status-badges">
    <span class="badge badge-warn" data-testid="evidence-label">数据标签：{{ label || '—' }}</span>
    <span class="badge badge-muted" data-testid="data-origin">数据来源：<span class="mono">{{ origin || '—' }}</span></span>
    <span v-if="statDate" class="badge badge-info" data-testid="stat-date">统计日：{{ statDate }}</span>
    <span class="badge badge-info" data-testid="as-of">数据截止：{{ formatDateTime(asOf) }}</span>
    <span v-if="stale" class="badge badge-danger" data-testid="stale-badge">{{ staleText }}</span>
  </div>
</template>