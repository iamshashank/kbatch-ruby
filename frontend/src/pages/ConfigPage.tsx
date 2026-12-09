import { useState } from 'react'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Chip from '@mui/material/Chip'
import FormControlLabel from '@mui/material/FormControlLabel'
import Grid from '@mui/material/Grid'
import MenuItem from '@mui/material/MenuItem'
import Stack from '@mui/material/Stack'
import Switch from '@mui/material/Switch'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import TextField from '@mui/material/TextField'
import Typography from '@mui/material/Typography'
import DeleteOutlineRoundedIcon from '@mui/icons-material/DeleteOutlineRounded'
import RestartAltRoundedIcon from '@mui/icons-material/RestartAltRounded'
import SaveOutlinedIcon from '@mui/icons-material/SaveOutlined'
import { apiDelete, apiPost } from '../api/client'
import { usePoll } from '../hooks/live'
import { useFeedback } from '../components/Feedback'
import { PageHeader } from '../components/PageHeader'
import { ErrorBanner } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'
import { monoSx } from '../components/MonoLink'

type ClusterParamSpec = {
  key: string
  label: string
  unit: string
  type: 'int' | 'float'
  min: number
  max: number
  default: number
  pod_field: string
  startup_field: string
  description: string
}

type RateLimitRule = {
  name: string
  kind: 'concurrent' | 'window' | 'bucket'
  limit: number
  span_ms: number
  enabled: boolean
  used: number
  remaining: number
  ttl_ms: number
  updated_at_ms: number
}

type ConfigPayload = {
  cluster_overrides: Record<string, string>
  cluster_schema: ClusterParamSpec[]
  rate_limiting_enabled: boolean
  rate_limiting_env_enabled: boolean
  rate_limits: RateLimitRule[]
  control_pods: Record<string, unknown>[]
  workers: Record<string, unknown>[]
  redis: Record<string, unknown>
  ruby_config: {
    service_name: string | null
    env: string
    brokers: string[]
    redis_pool_size: number
    rate_limit_redis_configured: boolean
    rate_limiting_enabled?: boolean
    encryption_key_ids: string[]
    spill_to_redis: boolean
    max_spill_size: number
    global_fair_budget: number
    lease_ttl_sec: number
  }
}

export function ConfigPage() {
  const { data, error, loading, refresh } = usePoll<ConfigPayload>('/api/config')
  const { notify } = useFeedback()
  const [drafts, setDrafts] = useState<Record<string, string>>({})
  const [busyKey, setBusyKey] = useState<string | null>(null)
  const [rlName, setRlName] = useState('')
  const [rlKind, setRlKind] = useState<'concurrent' | 'window' | 'bucket'>('window')
  const [rlLimit, setRlLimit] = useState('100')
  const [rlSpanMs, setRlSpanMs] = useState('60000')
  const [rlEnabled, setRlEnabled] = useState(true)
  const [rlBusy, setRlBusy] = useState(false)

  const toggleGlobalRateLimiting = async (enabled: boolean) => {
    setRlBusy(true)
    try {
      await apiPost('/api/config/rate_limiting', { enabled })
      notify(
        enabled ? 'Rate limiting enabled cluster-wide' : 'Rate limiting disabled cluster-wide (zero Redis Lua overhead)',
        enabled ? 'success' : 'warning'
      )
      refresh()
    } catch (e) {
      notify(e instanceof Error ? e.message : String(e), 'error')
    } finally {
      setRlBusy(false)
    }
  }

  const upsertRateLimit = async () => {
    if (!rlName.trim()) {
      notify('Limiter name is required', 'error')
      return
    }
    setRlBusy(true)
    try {
      await apiPost('/api/config/rate_limits', {
        name: rlName.trim(),
        kind: rlKind,
        limit: Number(rlLimit),
        span_ms: Number(rlSpanMs),
        enabled: rlEnabled,
      })
      notify(`Saved rate limiter "${rlName.trim()}"`, 'success')
      setRlName('')
      refresh()
    } catch (e) {
      notify(e instanceof Error ? e.message : String(e), 'error')
    } finally {
      setRlBusy(false)
    }
  }

  const toggleRuleEnabled = async (rule: RateLimitRule) => {
    setRlBusy(true)
    try {
      await apiPost('/api/config/rate_limits', {
        name: rule.name,
        kind: rule.kind,
        limit: rule.limit,
        span_ms: rule.span_ms,
        enabled: !rule.enabled,
      })
      notify(`${rule.name} ${!rule.enabled ? 'enabled' : 'disabled'}`, 'info')
      refresh()
    } catch (e) {
      notify(e instanceof Error ? e.message : String(e), 'error')
    } finally {
      setRlBusy(false)
    }
  }

  const resetRateLimit = async (name: string) => {
    setRlBusy(true)
    try {
      await apiPost(`/api/config/rate_limits/${encodeURIComponent(name)}/reset`)
      notify(`Reset counters for "${name}"`, 'info')
      refresh()
    } catch (e) {
      notify(e instanceof Error ? e.message : String(e), 'error')
    } finally {
      setRlBusy(false)
    }
  }

  const deleteRateLimit = async (name: string) => {
    setRlBusy(true)
    try {
      await apiDelete(`/api/config/rate_limits/${encodeURIComponent(name)}`)
      notify(`Deleted override for "${name}" (reverted to code defaults)`, 'info')
      refresh()
    } catch (e) {
      notify(e instanceof Error ? e.message : String(e), 'error')
    } finally {
      setRlBusy(false)
    }
  }

  const saveParam = async (spec: ClusterParamSpec) => {
    const raw = drafts[spec.key] ?? data?.cluster_overrides?.[spec.key] ?? String(spec.default)
    setBusyKey(spec.key)
    try {
      await apiPost('/api/config/cluster', { key: spec.key, value: raw })
      notify(`Updated ${spec.label} to ${raw} (propagated via kb:cfg:changed)`, 'success')
      setDrafts((d) => {
        const next = { ...d }
        delete next[spec.key]
        return next
      })
      refresh()
    } catch (e) {
      notify(e instanceof Error ? e.message : String(e), 'error')
    } finally {
      setBusyKey(null)
    }
  }

  const resetParam = async (spec: ClusterParamSpec) => {
    setBusyKey(spec.key)
    try {
      await apiPost('/api/config/cluster', { key: spec.key, reset: true })
      notify(`Reset ${spec.label} to startup default`, 'info')
      setDrafts((d) => {
        const next = { ...d }
        delete next[spec.key]
        return next
      })
      refresh()
    } catch (e) {
      notify(e instanceof Error ? e.message : String(e), 'error')
    } finally {
      setBusyKey(null)
    }
  }

  return (
    <>
      <PageHeader
        title="Cluster Configuration"
        subtitle="Live-tunable control-plane parameters (stored in kb:cfg:cluster, hot-reloaded in <50ms, backed up to kbatch.config) and read-only per-pod startup settings."
      />
      <ErrorBanner error={error} />
      {loading || !data ? (
        <LoadingBlock />
      ) : (
        <Stack spacing={2.5}>
          <Card variant="outlined">
            <CardHeader
              title="Live-Tunable Cluster Parameters"
              subheader="Changes apply immediately to all Go control pods without restart and are recorded in the Audit log."
              slotProps={{ title: { variant: 'h6' } }}
            />
            <TableContainer>
              <Table size="small">
                <TableHead>
                  <TableRow>
                    <TableCell>Parameter</TableCell>
                    <TableCell>Source</TableCell>
                    <TableCell align="right">Startup Default</TableCell>
                    <TableCell sx={{ width: 170 }}>Effective Value</TableCell>
                    <TableCell align="right" sx={{ width: 180 }}>Actions</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {(data.cluster_schema || []).map((spec) => {
                    const override = data.cluster_overrides?.[spec.key]
                    const isOverridden = override !== undefined && override !== ''
                    const pod0 = data.control_pods?.[0]
                    const startupVal = pod0?.[spec.startup_field] ?? spec.default
                    const effectiveVal = override ?? String(pod0?.[spec.pod_field] ?? spec.default)
                    const currentInput = drafts[spec.key] ?? effectiveVal
                    const isBusy = busyKey === spec.key

                    return (
                      <TableRow key={spec.key} hover>
                        <TableCell>
                          <Typography variant="body2" sx={{ fontWeight: 600 }}>
                            {spec.label}
                          </Typography>
                          <Typography variant="caption" color="text.secondary" sx={{ display: 'block' }}>
                            <span style={{ fontFamily: 'monospace' }}>{spec.key}</span> · {spec.description}
                          </Typography>
                        </TableCell>
                        <TableCell>
                          {isOverridden ? (
                            <Chip label="UI override" size="small" color="primary" variant="outlined" />
                          ) : (
                            <Chip label="Startup default" size="small" variant="outlined" />
                          )}
                        </TableCell>
                        <TableCell align="right" sx={monoSx}>
                          {String(startupVal)}
                        </TableCell>
                        <TableCell>
                          <TextField
                            size="small"
                            type="number"
                            value={currentInput}
                            onChange={(e) => setDrafts((d) => ({ ...d, [spec.key]: e.target.value }))}
                            slotProps={{
                              htmlInput: {
                                min: spec.min,
                                max: spec.max,
                                step: spec.type === 'float' ? 0.01 : 10,
                              },
                            }}
                            helperText={`${spec.unit} (${spec.min}–${spec.max})`}
                            sx={{ width: 155 }}
                          />
                        </TableCell>
                        <TableCell align="right">
                          <Stack direction="row" spacing={1} sx={{ justifyContent: 'flex-end' }}>
                            <Button
                              size="small"
                              variant="contained"
                              startIcon={<SaveOutlinedIcon />}
                              disabled={isBusy}
                              onClick={() => saveParam(spec)}
                            >
                              Save
                            </Button>
                            {isOverridden ? (
                              <Button
                                size="small"
                                variant="outlined"
                                color="inherit"
                                startIcon={<RestartAltRoundedIcon />}
                                disabled={isBusy}
                                onClick={() => resetParam(spec)}
                              >
                                Reset
                              </Button>
                            ) : null}
                          </Stack>
                        </TableCell>
                      </TableRow>
                    )
                  })}
                </TableBody>
              </Table>
            </TableContainer>
          </Card>

          <Card variant="outlined">
            <CardHeader
              title="Rate Limiting"
              subheader="Global kill-switch and live per-limiter overrides (kb:cfg:ratelimits). Changes propagate to Go & Ruby workers within 2 seconds with zero restart."
              slotProps={{ title: { variant: 'h6' } }}
              action={
                <Stack direction="row" spacing={1.5} sx={{ alignItems: 'center', pr: 1 }}>
                  <Chip
                    size="small"
                    color={data.rate_limiting_enabled ? 'success' : 'warning'}
                    label={data.rate_limiting_enabled ? 'Active' : 'Disabled (Bypassed)'}
                  />
                  <FormControlLabel
                    control={
                      <Switch
                        checked={Boolean(data.rate_limiting_enabled)}
                        disabled={rlBusy || !data.rate_limiting_env_enabled}
                        onChange={(e) => toggleGlobalRateLimiting(e.target.checked)}
                      />
                    }
                    label={data.rate_limiting_enabled ? 'Enabled' : 'Disabled'}
                  />
                </Stack>
              }
            />
            <CardContent sx={{ pt: 0 }}>
              {!data.rate_limiting_env_enabled && (
                <Typography variant="caption" color="warning.main" sx={{ display: 'block', mb: 1.5 }}>
                  Rate limiting is force-disabled via KBATCH_RATE_LIMITING_ENABLED=0 on this server.
                </Typography>
              )}
              <Stack direction={{ xs: 'column', md: 'row' }} spacing={1.5} sx={{ alignItems: { md: 'center' }, mb: 2 }}>
                <TextField
                  size="small"
                  label="Limiter Name"
                  placeholder="e.g. stripe-api"
                  value={rlName}
                  onChange={(e) => setRlName(e.target.value)}
                  sx={{ minWidth: 180 }}
                />
                <TextField
                  size="small"
                  select
                  label="Kind"
                  value={rlKind}
                  onChange={(e) => setRlKind(e.target.value as 'concurrent' | 'window' | 'bucket')}
                  sx={{ minWidth: 130 }}
                >
                  <MenuItem value="window">window (sliding)</MenuItem>
                  <MenuItem value="concurrent">concurrent (lease)</MenuItem>
                  <MenuItem value="bucket">bucket (fixed)</MenuItem>
                </TextField>
                <TextField
                  size="small"
                  type="number"
                  label="Limit"
                  value={rlLimit}
                  onChange={(e) => setRlLimit(e.target.value)}
                  slotProps={{ htmlInput: { min: 1 } }}
                  sx={{ width: 110 }}
                />
                <TextField
                  size="small"
                  type="number"
                  label="Span / Lease (ms)"
                  value={rlSpanMs}
                  onChange={(e) => setRlSpanMs(e.target.value)}
                  slotProps={{ htmlInput: { min: 1 } }}
                  sx={{ width: 150 }}
                />
                <FormControlLabel
                  control={<Switch size="small" checked={rlEnabled} onChange={(e) => setRlEnabled(e.target.checked)} />}
                  label="Enabled"
                />
                <Button
                  size="small"
                  variant="contained"
                  startIcon={<SaveOutlinedIcon />}
                  disabled={rlBusy}
                  onClick={upsertRateLimit}
                >
                  Save Rule
                </Button>
              </Stack>

              <TableContainer>
                <Table size="small">
                  <TableHead>
                    <TableRow>
                      <TableCell>Name</TableCell>
                      <TableCell>Kind</TableCell>
                      <TableCell align="right">Limit</TableCell>
                      <TableCell align="right">Span / Lease</TableCell>
                      <TableCell align="right">Live Usage</TableCell>
                      <TableCell>Status</TableCell>
                      <TableCell align="right">Actions</TableCell>
                    </TableRow>
                  </TableHead>
                  <TableBody>
                    {(data.rate_limits || []).length === 0 ? (
                      <TableRow>
                        <TableCell colSpan={7}>
                          <Typography variant="caption" color="text.secondary">
                            No UI rate-limiter overrides configured. Code-defined limiters use their default parameters unless globally disabled above.
                          </Typography>
                        </TableCell>
                      </TableRow>
                    ) : (
                      (data.rate_limits || []).map((rule) => (
                        <TableRow key={rule.name} hover>
                          <TableCell sx={monoSx}>{rule.name}</TableCell>
                          <TableCell>
                            <Chip size="small" variant="outlined" label={rule.kind} />
                          </TableCell>
                          <TableCell align="right" sx={monoSx}>{rule.limit}</TableCell>
                          <TableCell align="right" sx={monoSx}>
                            {rule.span_ms >= 1000 ? `${(rule.span_ms / 1000).toFixed(rule.span_ms % 1000 === 0 ? 0 : 1)}s` : `${rule.span_ms}ms`}
                          </TableCell>
                          <TableCell align="right" sx={monoSx}>
                            {rule.used} / {rule.limit}
                          </TableCell>
                          <TableCell>
                            <Switch
                              size="small"
                              checked={rule.enabled}
                              disabled={rlBusy}
                              onChange={() => toggleRuleEnabled(rule)}
                            />
                          </TableCell>
                          <TableCell align="right">
                              <Stack direction="row" spacing={0.5} sx={{ justifyContent: 'flex-end' }}>
                              <Button
                                size="small"
                                variant="outlined"
                                onClick={() => {
                                  setRlName(rule.name)
                                  setRlKind(rule.kind)
                                  setRlLimit(String(rule.limit))
                                  setRlSpanMs(String(rule.span_ms))
                                  setRlEnabled(rule.enabled)
                                }}
                              >
                                Edit
                              </Button>
                              <Button
                                size="small"
                                variant="outlined"
                                startIcon={<RestartAltRoundedIcon />}
                                disabled={rlBusy}
                                onClick={() => resetRateLimit(rule.name)}
                              >
                                Reset
                              </Button>
                              <Button
                                size="small"
                                color="error"
                                variant="outlined"
                                startIcon={<DeleteOutlineRoundedIcon />}
                                disabled={rlBusy}
                                onClick={() => deleteRateLimit(rule.name)}
                              >
                                Delete
                              </Button>
                            </Stack>
                          </TableCell>
                        </TableRow>
                      ))
                    )}
                  </TableBody>
                </Table>
              </TableContainer>
            </CardContent>
          </Card>

          <Grid container spacing={2}>
            <Grid size={{ xs: 12, lg: 7 }}>
              <Card variant="outlined" sx={{ height: '100%' }}>
                <CardHeader
                  title={`Control Plane Pods (${data.control_pods?.length ?? 0})`}
                  subheader="Effective & startup intervals reported by each pod heartbeat (read-only)."
                  slotProps={{ title: { variant: 'h6' } }}
                />
                <TableContainer>
                  <Table size="small">
                    <TableHead>
                      <TableRow>
                        <TableCell>Pod</TableCell>
                        <TableCell align="right">Plain / Tenant / Delay</TableCell>
                        <TableCell align="right">Poll Batch</TableCell>
                        <TableCell align="right">RAM Breaker</TableCell>
                        <TableCell align="right">Reclaim / Maint</TableCell>
                      </TableRow>
                    </TableHead>
                    <TableBody>
                      {(data.control_pods || []).map((p, idx) => (
                        <TableRow key={String(p.pod_id ?? idx)} hover>
                          <TableCell sx={monoSx}>{String(p.pod_id ?? '—')}</TableCell>
                          <TableCell align="right" sx={monoSx}>
                            {String(p.plain_window ?? '—')} / {String(p.tenant_window ?? '—')} / {String(p.delayed_window ?? '—')}
                          </TableCell>
                          <TableCell align="right" sx={monoSx}>{String(p.poll_batch_max ?? '—')}</TableCell>
                          <TableCell align="right" sx={monoSx}>
                            {p.max_redis_memory_ratio != null ? `${Math.round(Number(p.max_redis_memory_ratio) * 100)}%` : '—'}
                          </TableCell>
                          <TableCell align="right" sx={monoSx}>
                            {p.reclaim_interval_sec != null ? `${p.reclaim_interval_sec}s / ${p.maintenance_interval_sec}s` : '—'}
                          </TableCell>
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                </TableContainer>
              </Card>
            </Grid>

            <Grid size={{ xs: 12, lg: 5 }}>
              <Card variant="outlined" sx={{ height: '100%' }}>
                <CardHeader
                  title="Web / Ruby Process & Infrastructure (Read-Only)"
                  subheader="Startup env configuration — secrets are never exposed."
                  slotProps={{ title: { variant: 'h6' } }}
                />
                <CardContent sx={{ pt: 0 }}>
                  <Table size="small">
                    <TableBody>
                      <TableRow>
                        <TableCell>Service / Env</TableCell>
                        <TableCell align="right" sx={monoSx}>
                          {data.ruby_config?.service_name || '—'} ({data.ruby_config?.env})
                        </TableCell>
                      </TableRow>
                      <TableRow>
                        <TableCell>Kafka Brokers</TableCell>
                        <TableCell align="right" sx={monoSx}>
                          {(data.ruby_config?.brokers || []).join(', ')}
                        </TableCell>
                      </TableRow>
                      <TableRow>
                        <TableCell>Redis Pool / Dedicated Rate-Limit Redis</TableCell>
                        <TableCell align="right" sx={monoSx}>
                          {data.ruby_config?.redis_pool_size} / {data.ruby_config?.rate_limit_redis_configured ? 'Dedicated' : 'Shared'}
                        </TableCell>
                      </TableRow>
                      <TableRow>
                        <TableCell>Encryption Key IDs</TableCell>
                        <TableCell align="right" sx={monoSx}>
                          {data.ruby_config?.encryption_key_ids?.length ? data.ruby_config.encryption_key_ids.join(', ') : 'Disabled'}
                        </TableCell>
                      </TableRow>
                      <TableRow>
                        <TableCell>Global Fair Budget / Lease TTL</TableCell>
                        <TableCell align="right" sx={monoSx}>
                          {data.ruby_config?.global_fair_budget} / {data.ruby_config?.lease_ttl_sec}s
                        </TableCell>
                      </TableRow>
                      <TableRow>
                        <TableCell>Redis Policy / AOF</TableCell>
                        <TableCell align="right" sx={monoSx}>
                          {String(data.redis?.maxmemory_policy ?? '—')} / {String(data.redis?.appendonly ?? '—')}
                        </TableCell>
                      </TableRow>
                    </TableBody>
                  </Table>
                </CardContent>
              </Card>
            </Grid>
          </Grid>
        </Stack>
      )}
    </>
  )
}
