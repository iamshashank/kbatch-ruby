declare global {
  interface Window {
    __KB_MOUNT__?: string
    __KB_VERSION__?: string
  }
}

export function mountBase(): string {
  const m = typeof window !== 'undefined' ? window.__KB_MOUNT__ || '' : ''
  return m.replace(/\/$/, '')
}

export function apiUrl(path: string): string {
  return `${mountBase()}${path.startsWith('/') ? path : `/${path}`}`
}

async function parseJson<T>(res: Response): Promise<T> {
  const text = await res.text()
  try {
    return JSON.parse(text) as T
  } catch {
    throw new Error(text || res.statusText)
  }
}

export async function apiGet<T>(path: string): Promise<T> {
  const res = await fetch(apiUrl(path), { credentials: 'same-origin', headers: { Accept: 'application/json' } })
  if (!res.ok) {
    const body = await parseJson<{ error?: string }>(res).catch(() => ({}) as { error?: string })
    throw new Error(body.error || `HTTP ${res.status}`)
  }
  return parseJson<T>(res)
}

/** Every mutation carries X-KBatch-Request: the server rejects POSTs without it (CSRF guard). */
export async function apiPost<T = { ok: boolean }>(path: string, body?: unknown): Promise<T> {
  const res = await fetch(apiUrl(path), {
    method: 'POST',
    credentials: 'same-origin',
    headers: { Accept: 'application/json', 'Content-Type': 'application/json', 'X-KBatch-Request': '1' },
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  const data = await parseJson<T & { error?: string }>(res)
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`)
  return data
}

export async function apiDelete<T = { ok: boolean }>(path: string): Promise<T> {
  const res = await fetch(apiUrl(path), {
    method: 'DELETE',
    credentials: 'same-origin',
    headers: { Accept: 'application/json', 'X-KBatch-Request': '1' },
  })
  const data = await parseJson<T & { error?: string }>(res)
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`)
  return data
}

export type OpsAck = { ok: boolean; command_id: string }
export type OpsResult = { done: boolean; result: Record<string, unknown> | null }

/** Ops commands are executed asynchronously by the Go control plane; poll for the result. */
export async function waitForOp(id: string, timeoutMs = 15000): Promise<Record<string, unknown> | null> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const r = await apiGet<OpsResult>(`/api/ops/${encodeURIComponent(id)}`)
    if (r.done) return r.result
    await new Promise((res) => setTimeout(res, 700))
  }
  return null
}

// ---------- types ----------

export type Census = {
  kafka_backlog: number
  ready: number
  running: number
  scheduled: number
  retries: number
  dispatching: number
  outbox: number
  dead: number
  jobs_left: number
}

export type HealthCheck = { level: 'critical' | 'warning' | 'info'; area: string; message: string }

export type PerfPoint = {
  t_ms: number
  ok: number
  retry: number
  dlt: number
  ingested: number
  scheduled: number
  lost: number
  avg_ms: number | null
}

export type PerfRow = {
  name: string
  ok: number
  retry: number
  dlt: number
  executed: number
  avg_ms: number | null
  per_min: number
  error_rate: number
  spark: number[]
}

export type Latency = {
  p50: number | null
  p90: number | null
  p95: number | null
  p99: number | null
  count?: number
  histogram: { le: string; count: number }[]
}

export type TenantPerfRow = PerfRow & {
  weight: number | null
  cap: number | null
  paused: boolean
  ready: number
  inflight: number
  cpu_ms: number
  share_pct: number
  expected_share_pct: number | null
  cpu_share_pct: number
}

export type TenantSeries = {
  name: string
  data: number[]
}

export type FairnessSummary = {
  jain_throughput: number | null
  jain_cpu: number | null
  active_tenants: number
  total_tenant_jobs: number
  paused_tenants: number
  top_tenant: string | null
  top_share_pct: number | null
}

export type Performance = {
  range: string
  minutes: number
  bucket_sec: number
  series: PerfPoint[]
  totals: Record<string, number | null>
  latency: Latency
  by_queue: PerfRow[]
  by_type: PerfRow[]
  by_tenant?: TenantPerfRow[]
  tenant_series?: TenantSeries[]
  fairness?: FairnessSummary
}

export type QueueList = { runtime: string; priority?: number; tenant?: string; ready: number; desc?: string }

export type Queue = {
  name: string
  kind: 'plain' | 'fair'
  lane?: string
  lists: QueueList[]
  runtimes: string[]
  tenants?: number
  ready: number
  kafka_backlog: number
  expired: number
  running: number
  scheduled: number
  retries: number
  jobs_left: number
  paused: boolean
  config: Record<string, unknown>
  topic: { topic?: string; partitions?: number; replication_factor?: number; retention_ms?: number; warnings?: string[] }
  perf: PerfRow
}

export type ReadyJob = {
  id: string
  runtime: string
  queue: string
  lane: string
  tenant: string
  batch_id: string
  attempt: number
  max_attempts: number
  type: string
  args: unknown
  enqueued_at_ms?: number
  expire_at_ms?: number
  last_error?: string
  decoded: boolean
}

export type BusyJob = {
  id: string
  q: string
  rt: string
  lane?: string
  tnt?: string
  wid?: string
  type?: string
  att?: string
  max_att?: string
  chk_at?: string
  bid?: string
  running_ms?: number
  lease_expires_ms: number
}

export type QueueDetail = Queue & {
  jobs: ReadyJob[]
  jobs_total: number
  running_jobs: BusyJob[]
  default_window?: number | null
  offset: number
  limit: number
}

export type Overview = {
  updated_ms?: number
  census: Census
  outboxes: Record<string, number>
  workers: { count: number; busy_slots: number; total_slots: number; by_runtime: Record<string, number> }
  control_pods: number
  batch_counts: Record<string, string>
  throughput: { series: PerfPoint[]; totals: Record<string, number | null>; latency: Latency; bucket_sec: number }
  checks: HealthCheck[]
  alerts: Record<string, unknown>[]
  queues: Queue[]
}

export type Busy = {
  captured_at_ms?: number
  total: number
  truncated?: boolean
  by_queue: Record<string, number>
  by_worker: Record<string, number>
  by_type: Record<string, number>
  jobs: BusyJob[]
}

export type SchedItem = {
  member: string
  id: string
  partition: number
  offset: number
  type: string
  queue: string
  attempt: number
  tenant: string
  runtime: string
  run_at_ms: number
  retry: boolean
  overdue: boolean
}

export type Scheduled = {
  summary: {
    total?: number
    dispatching?: number
    overdue?: number
    retries?: number
    next_due_ms?: number
    truncated?: boolean
    by_queue?: Record<string, { scheduled: number; retries: number }>
  }
  items: SchedItem[]
  total: number
  offset: number
  limit: number
}

export type Envelope = {
  id: string
  type: string
  rt: string
  q: string
  fair?: string
  tnt?: string
  args?: unknown
  bid?: string
  att: number
  max_att: number
  enq_at?: number
  err?: string
  err_cls?: string
}

export type DLTItem = {
  id: string
  reason: string
  failed_at_ms: number
  error_class?: string
  error_message?: string
  backtrace?: string
  kafka_partition: number
  kafka_offset: number
  source?: string
  raw?: string
  envelope: Envelope | null
}

export type Batch = {
  id: string
  description?: string
  status: string
  total_jobs: number
  touched_count: number
  completed_count: number
  failed_count: number
  created_at_ms: number
  finished_at_ms: number
  [k: string]: unknown
}

export type Worker = {
  worker_id: string
  runtime: string
  hostname?: string
  pid?: number
  busy_slots: number
  total_slots: number
  queues?: string[] | null
  rss_mb?: number
  started_ms: number
  updated_ms: number
  running_jobs: number
  quiet?: boolean
}

export type ControlPod = { pod_id: string; hostname?: string; pid?: number; started_ms: number; updated_ms: number }

export type PartitionLag = { partition: number; start: number; end: number; committed: number; lag: number; expired: number }

export type TopicHealth = {
  topic: string
  queue?: string
  partitions: number
  replication_factor: number
  under_replicated: number
  retention_ms: number
  min_insync_replicas: number
  lag: number
  expired: number
  partition_lag: PartitionLag[]
  warnings?: string[]
}

export type KafkaView = {
  captured_at_ms?: number
  group?: string
  brokers?: number
  total_lag?: number
  total_expired?: number
  topics?: TopicHealth[]
}

export type HealthView = {
  checks: HealthCheck[]
  redis: Record<string, unknown>
  kafka: KafkaView
  alerts: Record<string, unknown>[]
}

export type CronSpec = {
  name: string
  cron: string
  tz?: string
  job_type: string
  queue?: string
  runtime?: string
  tenant_id?: string
  args?: Record<string, unknown>
  misfire_policy?: string
  enabled: boolean
  updated_at_ms?: number
}

export type ConfigView = {
  queues: Record<string, Record<string, unknown>>
  paused_queues: string[]
  cron_specs: Record<string, CronSpec>
  cron_states: Record<string, Record<string, unknown>>
  tenant_guard: Record<string, string>
  handlers: Record<string, Record<string, unknown>>
  tenants: {
    weights?: Record<string, string>
    caps?: Record<string, string>
    paused_tenants?: string[]
    inflight_time?: Record<string, string>
    inflight_throughput?: Record<string, string>
    vtime_go_time?: Record<string, string>
    vtime_ruby_time?: Record<string, string>
  }
}

export type AuditEntry = {
  id?: string
  op: string
  params?: Record<string, string>
  ids?: number
  by?: string
  requested_ms?: number
  result?: Record<string, unknown>
}
