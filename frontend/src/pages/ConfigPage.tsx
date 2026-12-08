import { useState } from 'react'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import Stack from '@mui/material/Stack'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import TextField from '@mui/material/TextField'
import Typography from '@mui/material/Typography'
import RestartAltRoundedIcon from '@mui/icons-material/RestartAltRounded'
import SaveOutlinedIcon from '@mui/icons-material/SaveOutlined'
import { apiPost } from '../api/client'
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

type ConfigPayload = {
  cluster_overrides: Record<string, string>
  cluster_schema: ClusterParamSpec[]
  control_pods: Record<string, unknown>[]
  workers: Record<string, unknown>[]
  redis: Record<string, unknown>
  ruby_config: {
    service_name: string | null
    env: string
    brokers: string[]
    redis_pool_size: number
    rate_limit_redis_configured: boolean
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
