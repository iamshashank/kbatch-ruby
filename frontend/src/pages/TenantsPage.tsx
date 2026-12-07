import { useEffect, useMemo, useState } from 'react'
import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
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
import FormControlLabel from '@mui/material/FormControlLabel'
import { useTheme } from '@mui/material/styles'
import { PieChart } from '@mui/x-charts/PieChart'
import { apiPost, type ConfigView, type Overview } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtNum } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { ErrorBanner } from '../components/Common'
import { useFeedback } from '../components/Feedback'
import { LoadingBlock } from '../components/LoadingBlock'
import { TenantChip } from '../components/TenantChip'

type Row = { tenant: string; weight: string; cap: string; paused: boolean; inflight: number; ready: number }

function GuardCard({ cfg, onSaved }: { cfg: Record<string, string>; onSaved: () => void }) {
  const [form, setForm] = useState({ enabled: false, min_samples: '20', error_rate_threshold: '0.5', action: 'throttle' })
  const [dirty, setDirty] = useState(false)
  const { notify } = useFeedback()
  useEffect(() => {
    if (!dirty) {
      setForm({
        enabled: cfg.enabled === 'true' || cfg.enabled === '1',
        min_samples: cfg.min_samples || '20',
        error_rate_threshold: cfg.error_rate_threshold || '0.5',
        action: cfg.action || 'throttle',
      })
    }
  }, [cfg, dirty])
  const upd = (patch: Partial<typeof form>) => {
    setDirty(true)
    setForm((f) => ({ ...f, ...patch }))
  }
  const save = async () => {
    try {
      await apiPost('/api/tenant_guard', { ...form, min_samples: Number(form.min_samples), error_rate_threshold: Number(form.error_rate_threshold) })
      setDirty(false)
      notify('Tenant guard saved')
      onSaved()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }
  return (
    <Card variant="outlined" sx={{ height: '100%' }}>
      <CardHeader title="Tenant guard" subheader="Automatically throttles or pauses a tenant whose error rate spikes, protecting everyone else." slotProps={{ title: { variant: 'h6' } }} />
      <CardContent sx={{ pt: 0 }}>
        <Stack spacing={2}>
          <FormControlLabel control={<Switch checked={form.enabled} onChange={(_, v) => upd({ enabled: v })} />} label={form.enabled ? 'Enabled' : 'Disabled'} />
          <Stack direction="row" spacing={2}>
            <TextField label="Min samples / min" type="number" value={form.min_samples} onChange={(e) => upd({ min_samples: e.target.value })} disabled={!form.enabled} />
            <TextField label="Error rate threshold" type="number" slotProps={{ htmlInput: { step: 0.05, min: 0, max: 1 } }} value={form.error_rate_threshold} onChange={(e) => upd({ error_rate_threshold: e.target.value })} disabled={!form.enabled} />
          </Stack>
          <TextField select label="Action" value={form.action} onChange={(e) => upd({ action: e.target.value })} disabled={!form.enabled}>
            <MenuItem value="throttle">Throttle (reduce weight)</MenuItem>
            <MenuItem value="pause">Pause tenant</MenuItem>
          </TextField>
          <Box>
            <Button variant="contained" onClick={() => void save()} disabled={!dirty}>
              Save
            </Button>
          </Box>
        </Stack>
      </CardContent>
    </Card>
  )
}

export function TenantsPage() {
  const { data, error, loading, refresh } = usePoll<ConfigView>('/api/config')
  const { data: ov } = usePoll<Overview>('/api/overview')
  const { data: qd } = usePoll<{ queues: { name: string; kind: string; lists: { tenant?: string; ready: number }[] }[] }>('/api/queues')
  const { notify } = useFeedback()
  const theme = useTheme()
  const [edit, setEdit] = useState({ tenant: '', weight: '', cap: '' })

  const rows: Row[] = useMemo(() => {
    const t = data?.tenants || {}
    const ready: Record<string, number> = {}
    for (const q of qd?.queues || []) if (q.kind === 'fair') for (const l of q.lists) if (l.tenant) ready[l.tenant] = (ready[l.tenant] || 0) + l.ready
    const names = new Set([...Object.keys(t.weights || {}), ...Object.keys(t.caps || {}), ...(t.paused_tenants || []), ...Object.keys(t.inflight_time || {}), ...Object.keys(t.inflight_throughput || {}), ...Object.keys(ready)])
    return Array.from(names)
      .sort()
      .map((n) => ({
        tenant: n,
        weight: t.weights?.[n] || '',
        cap: t.caps?.[n] || '',
        paused: (t.paused_tenants || []).includes(n),
        inflight: Number(t.inflight_time?.[n] || 0) + Number(t.inflight_throughput?.[n] || 0),
        ready: ready[n] || 0,
      }))
  }, [data, qd])

  const pause = async (tenant: string, paused: boolean) => {
    try {
      await apiPost('/api/tenants/pause', { tenant_id: tenant, paused })
      notify(`${tenant} ${paused ? 'paused' : 'resumed'}`, paused ? 'warning' : 'success')
      void refresh()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }
  const save = async () => {
    try {
      await apiPost('/api/tenants/weight', { tenant_id: edit.tenant, weight: edit.weight, max_in_flight: edit.cap === '' ? undefined : Number(edit.cap) })
      notify(`Fairness settings for ${edit.tenant} saved`)
      setEdit({ tenant: '', weight: '', cap: '' })
      void refresh()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }

  if (loading) return <LoadingBlock />
  const share = rows.filter((r) => r.inflight > 0)

  return (
    <>
      <PageHeader title="Tenants & fairness" subtitle="Weighted fair queuing across tenants on the fair:time and fair:throughput lanes. Weights set each tenant's share of worker capacity; caps bound concurrency." />
      <ErrorBanner error={error} />
      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, md: 4 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="Running share" subheader={`${fmtNum(ov?.census.running)} jobs running`} slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0 }}>
              {share.length ? (
                <PieChart height={220} series={[{ innerRadius: 50, paddingAngle: 1.5, cornerRadius: 4, data: share.map((r, i) => ({ id: i, value: r.inflight, label: r.tenant })) }]} hideLegend />
              ) : (
                <Typography variant="body2" color="text.secondary" sx={{ py: 8, textAlign: 'center' }}>
                  No fair-lane jobs running.
                </Typography>
              )}
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, md: 4 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="Set weight / cap" slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0 }}>
              <Stack spacing={2}>
                <TextField label="Tenant ID" value={edit.tenant} onChange={(e) => setEdit((s) => ({ ...s, tenant: e.target.value }))} />
                <Stack direction="row" spacing={2}>
                  <TextField label="Weight" placeholder="1.0" type="number" value={edit.weight} onChange={(e) => setEdit((s) => ({ ...s, weight: e.target.value }))} helperText="Empty = default" />
                  <TextField label="Max in flight" placeholder="0" type="number" value={edit.cap} onChange={(e) => setEdit((s) => ({ ...s, cap: e.target.value }))} helperText="0 = no cap" />
                </Stack>
                <Box>
                  <Button variant="contained" disabled={!edit.tenant.trim()} onClick={() => void save()}>
                    Save
                  </Button>
                </Box>
              </Stack>
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, md: 4 }}>
          <GuardCard cfg={data?.tenant_guard || {}} onSaved={() => void refresh()} />
        </Grid>
      </Grid>
      <Card variant="outlined">
        <TableContainer>
          <Table size="small">
            <TableHead>
              <TableRow>
                <TableCell>Tenant</TableCell>
                <TableCell>Processing</TableCell>
                <TableCell align="right">Weight</TableCell>
                <TableCell align="right">Max in flight</TableCell>
                <TableCell align="right">Running</TableCell>
                <TableCell align="right">Ready</TableCell>
                <TableCell />
              </TableRow>
            </TableHead>
            <TableBody>
              {rows.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={7}>
                    <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                      No tenants seen yet.
                    </Typography>
                  </TableCell>
                </TableRow>
              ) : null}
              {rows.map((r) => (
                <TableRow key={r.tenant} hover>
                  <TableCell>
                    <TenantChip tenantId={r.tenant} />
                  </TableCell>
                  <TableCell>
                    <Stack direction="row" sx={{ alignItems: 'center' }}>
                      <Switch size="small" color="success" checked={!r.paused} onChange={(_, on) => void pause(r.tenant, !on)} />
                      <Typography variant="caption" color={r.paused ? 'warning.main' : 'success.main'}>
                        {r.paused ? 'Paused' : 'Active'}
                      </Typography>
                    </Stack>
                  </TableCell>
                  <TableCell align="right">{r.weight || <Typography variant="caption" color="text.secondary">default</Typography>}</TableCell>
                  <TableCell align="right">{r.cap || '∞'}</TableCell>
                  <TableCell align="right" sx={{ color: r.inflight ? theme.palette.success.main : undefined }}>
                    {fmtNum(r.inflight)}
                  </TableCell>
                  <TableCell align="right">{fmtNum(r.ready)}</TableCell>
                  <TableCell align="right">
                    <Button size="small" onClick={() => setEdit({ tenant: r.tenant, weight: r.weight, cap: r.cap })}>
                      Edit
                    </Button>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </TableContainer>
      </Card>
    </>
  )
}
