// Display labels for the 21 HBase profile fields (risk:client_profile_snapshot).
export const PROFILE_FIELD_LABELS = {
  batch_id: '批次号',
  data_origin: '数据来源',
  evidence_label: '数据标签',
  stat_date: '统计日期',
  target: '目标违约标签',
  age_band: '年龄段',
  income_band: '收入段',
  education_segment: '教育程度',
  region_rating_segment: '地区等级',
  amt_credit: '授信金额（元）',
  employment_sentinel_flag: '在职天数哨兵标记',
  clean_days_employed: '清洗后在职天数',
  active_account_cnt: '征信在贷账户数',
  bureau_covered_flag: '征信覆盖标记',
  bureau_has_overdue: '征信当前逾期标记',
  prev_app_cnt: '历史申请笔数',
  prev_refused_cnt: '历史拒贷笔数',
  due_instalment_cnt: '到期分期笔数',
  due_dpd_pos_cnt: '到期逾期分期笔数',
  due_dpd30_cnt: '到期 M1+ 分期笔数',
  channel_event_cnt: '渠道事件数',
}

export const PROFILE_FIELD_ORDER = Object.keys(PROFILE_FIELD_LABELS)

export function profileFieldLabel(key) {
  return PROFILE_FIELD_LABELS[key] || key
}