<script setup>
import { computed } from 'vue'
import { percentWidth } from '../format.js'

const props = defineProps({
  items: { type: Array, default: () => [] },
  testid: { type: String, default: 'bar-chart' },
})

const maxValue = computed(() => {
  let m = 0
  props.items.forEach((it) => {
    const n = Number(it.raw !== undefined ? it.raw : it.value)
    if (Number.isFinite(n) && n > m) m = n
  })
  return m
})

function widthOf(it) {
  return percentWidth(it.raw !== undefined ? it.raw : it.value, maxValue.value)
}
</script>

<template>
  <div class="bar-chart" :data-testid="testid">
    <div v-for="(it, idx) in items" :key="idx" class="bar-row" :data-bar-label="it.label">
      <div class="bar-label" :title="it.label">{{ it.label }}</div>
      <div class="bar-track"><div class="bar-fill" :style="{ width: widthOf(it) + '%' }"></div></div>
      <div class="bar-value">{{ it.display }}</div>
    </div>
    <div v-if="!items.length" class="muted small">暂无可绘制的数据</div>
  </div>
</template>