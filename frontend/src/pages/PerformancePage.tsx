import { useState } from 'react'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Grid from '@mui/material/Grid'
import Stack from '@mui/material/Stack'
import Tab from '@mui/material/Tab'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import Tabs from '@mui/material/Tabs'
import ToggleButton from '@mui/material/ToggleButton'
import ToggleButtonGroup from '@mui/material/ToggleButtonGroup'
import Typography from '@mui/material/Typography'
import LinearProgress from '@mui/material/LinearProgress'
import SpeedRoundedIcon from '@mui/icons-material/SpeedRounded'
import TaskAltRoundedIcon from '@mui/icons-material/TaskAltRounded'
import TimerOutlinedIcon from '@mui/icons-material/TimerOutlined'
import ReplayRoundedIcon from '@mui/icons-material/ReplayRounded'
import CloudDownloadOutlinedIcon from '@mui/icons-material/CloudDownloadOutlined'
import ReportGmailerrorredRoundedIcon from '@mui/icons-material/ReportGmailerrorredRounded'
import Chip from '@mui/material/Chip'
import BalanceRoundedIcon from '@mui/icons-material/BalanceRounded'
import GroupsRoundedIcon from '@mui/icons-material/GroupsRounded'
import MemoryRoundedIcon from '@mui/icons-material/MemoryRounded'
import PieChartOutlineRoundedIcon from '@mui/icons-material/PieChartOutlineRounded'
import type { Performance, PerfRow, TenantPerfRow } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtDuration, fmtNum, fmtPct } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { LatencyChart, LatencyHistogram, MiniSpark, TenantFairShareChart, TenantThroughputChart, ThroughputChart } from '../components/Charts'
import { ErrorBanner } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'
import { monoSx } from '../components/MonoLink'

const RANGES = ['15m', '1h', '3h', '12h', '24h', '48h']

function PerfTable({ rows, label }: { rows: PerfRow[]; label: string }) {
  const max = Math.max(1, ...rows.map((r) => r.executed))
  if (!rows.length) {
    return (
      <Typography variant="body2" color="text.secondary" sx={{ p: 3, textAlign: 'center' }}>
        No executions in this window.
      </Typography>
    )
  }
  return (
    <TableContainer>
      <Table size="small">
        <TableHead>
          <TableRow>
            <TableCell>{label}</TableCell>
            <TableCell sx={{ width: 200 }}>Executed</TableCell>
            <TableCell align="right">Per min</TableCell>
            <TableCell align="right">Succeeded</TableCell>
            <TableCell align="right">Retried</TableCell>
            <TableCell align="right">Dead</TableCell>
            <TableCell align="right">Error rate</TableCell>
            <TableCell align="right">Avg time</TableCell>
            <TableCell>Trend</TableCell>
          </TableRow>
        </TableHead>
        <TableBody>
          {rows.map((r) => (
            <TableRow key={r.name} hover>
              <TableCell sx={{ ...monoSx, maxWidth: 320, overflow: 'hidden', textOverflow: 'ellipsis' }} title={r.name}>
                {r.name}
              </TableCell>
              <TableCell>
                <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                  <LinearProgress variant="determinate" value={(r.executed / max) * 100} sx={{ flex: 1, height: 6, borderRadius: 3 }} />
                  <Typography variant="body2" sx={{ minWidth: 56, textAlign: 'right', fontVariantNumeric: 'tabular-nums' }}>
                    {fmtNum(r.executed)}
                  </Typography>
                </Stack>
              </TableCell>
              <TableCell align="right">{r.per_min.toFixed(r.per_min < 10 ? 2 : 0)}</TableCell>
              <TableCell align="right">{fmtNum(r.ok)}</TableCell>
              <TableCell align="right" sx={{ color: r.retry ? 'warning.main' : undefined }}>
                {fmtNum(r.retry)}
              </TableCell>
              <TableCell align="right" sx={{ color: r.dlt ? 'error.main' : undefined }}>
                {fmtNum(r.dlt)}
              </TableCell>
              <TableCell align="right" sx={{ color: r.error_rate > 0.05 ? 'error.main' : undefined }}>
                {fmtPct(r.error_rate)}
              </TableCell>
              <TableCell align="right">{fmtDuration(r.avg_ms)}</TableCell>
              <TableCell>
                <MiniSpark data={r.spark} tone={r.error_rate > 0.05 ? 'error' : 'primary'} />
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </TableContainer>
  )
}

function TenantPerfTable({ rows }: { rows: TenantPerfRow[] }) {
  const max = Math.max(1, ...rows.map((r) => r.executed))
  if (!rows.length) {
    return (
      <Typography variant="body2" color="text.secondary" sx={{ p: 3, textAlign: 'center' }}>
        No tenant-scoped executions in this window.
      </Typography>
    )
  }
  return (
    <TableContainer>
      <Table size="small">
        <TableHead>
          <TableRow>
            <TableCell>Tenant</TableCell>
            <TableCell align="right">Weight</TableCell>
            <TableCell align="right">Cap</TableCell>
            <TableCell sx={{ width: 180 }}>Executed</TableCell>
            <TableCell align="right">Per min</TableCell>
            <TableCell align="right">Actual / Expected %</TableCell>
            <TableCell align="right">CPU share</TableCell>
            <TableCell align="right">Error rate</TableCell>
            <TableCell align="right">Avg time</TableCell>
            <TableCell>Trend</TableCell>
          </TableRow>
        </TableHead>
        <TableBody>
          {rows.map((r) => (
            <TableRow key={r.name} hover>
              <TableCell sx={{ ...monoSx, maxWidth: 220, overflow: 'hidden', textOverflow: 'ellipsis' }} title={r.name}>
                <Stack direction="row" spacing={0.75} sx={{ alignItems: 'center' }}>
                  <span>{r.name}</span>
                  {r.paused ? <Chip label="paused" size="small" color="warning" variant="outlined" sx={{ height: 18, fontSize: 10 }} /> : null}
                </Stack>
              </TableCell>
              <TableCell align="right">{r.weight != null ? `${r.weight}x` : '—'}</TableCell>
              <TableCell align="right">{r.cap != null ? fmtNum(r.cap) : '—'}</TableCell>
              <TableCell>
                <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                  <LinearProgress variant="determinate" value={(r.executed / max) * 100} sx={{ flex: 1, height: 6, borderRadius: 3 }} />
                  <Typography variant="body2" sx={{ minWidth: 52, textAlign: 'right', fontVariantNumeric: 'tabular-nums' }}>
                    {fmtNum(r.executed)}
                  </Typography>
                </Stack>
              </TableCell>
              <TableCell align="right">{r.per_min.toFixed(r.per_min < 10 ? 2 : 0)}</TableCell>
              <TableCell align="right" sx={{ fontVariantNumeric: 'tabular-nums' }}>
                {r.share_pct.toFixed(1)}%
                {r.expected_share_pct != null ? (
                  <Typography component="span" variant="caption" color="text.secondary">
                    {' '}/ {r.expected_share_pct.toFixed(1)}%
                  </Typography>
                ) : null}
              </TableCell>
              <TableCell align="right">{r.cpu_share_pct.toFixed(1)}%</TableCell>
              <TableCell align="right" sx={{ color: r.error_rate > 0.05 ? 'error.main' : undefined }}>
                {fmtPct(r.error_rate)}
              </TableCell>
              <TableCell align="right">{fmtDuration(r.avg_ms)}</TableCell>
              <TableCell>
                <MiniSpark data={r.spark} tone={r.error_rate > 0.05 ? 'error' : 'primary'} />
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </TableContainer>
  )
}

export function PerformancePage() {
  const [range, setRange] = useState('1h')
  const [tab, setTab] = useState(0)
  const { data, error, loading } = usePoll<Performance>(`/api/performance?range=${range}`)

  const t = data?.totals || {}
  const n = (k: string) => Number(t[k] || 0)

  return (
    <>
      <PageHeader
        title="Performance"
        subtitle="Throughput, latency and failure rates from per-minute counters written atomically with every ack."
        actions={
          <ToggleButtonGroup size="small" exclusive value={range} onChange={(_, v) => v && setRange(v)}>
            {RANGES.map((r) => (
              <ToggleButton key={r} value={r} sx={{ px: 1.5 }}>
                {r}
              </ToggleButton>
            ))}
          </ToggleButtonGroup>
        }
      />
      <ErrorBanner error={error} />
      {loading || !data ? (
        <LoadingBlock />
      ) : (
        <>
          <Grid container spacing={2} sx={{ mb: 2 }}>
            <Grid size={{ xs: 12, sm: 6, md: 4, lg: 2 }}>
              <StatTile label="Executed" value={fmtNum(n('executed'))} caption={`${Number(t.per_min || 0).toFixed(1)} per minute`} icon={<SpeedRoundedIcon />} />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 4, lg: 2 }}>
              <StatTile label="Success rate" value={n('executed') ? fmtPct(1 - Number(t.error_rate || 0)) : '—'} caption={`${fmtNum(n('ok'))} succeeded · ${fmtNum(n('expired'))} expired (counted as success)`} icon={<TaskAltRoundedIcon />} tone="success" />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 4, lg: 2 }}>
              <StatTile label="Retried" value={fmtNum(n('retry'))} caption="Re-scheduled with backoff" icon={<ReplayRoundedIcon />} tone="warning" />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 4, lg: 2 }}>
              <StatTile label="Dead-lettered" value={fmtNum(n('dlt'))} caption={`${fmtNum(n('dlt_ext'))} purged or corrupt`} icon={<ReportGmailerrorredRoundedIcon />} tone="error" />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 4, lg: 2 }}>
              <StatTile label="Ingested" value={fmtNum(n('ingested'))} caption={`${fmtNum(n('scheduled'))} scheduled for later`} icon={<CloudDownloadOutlinedIcon />} tone="secondary" />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 4, lg: 2 }}>
              <StatTile
                label="Latency p50 / p95 / p99"
                value={data.latency.p95 != null ? `≤ ${fmtDuration(data.latency.p95)}` : '—'}
                caption={`p50 ≤ ${fmtDuration(data.latency.p50)} · p99 ≤ ${fmtDuration(data.latency.p99)}`}
                icon={<TimerOutlinedIcon />}
                tone="info"
              />
            </Grid>
          </Grid>

          {n('lost') > 0 ? (
            <Card variant="outlined" sx={{ mb: 2, borderColor: 'error.main' }}>
              <CardContent>
                <Typography color="error" variant="subtitle2">
                  {fmtNum(n('lost'))} leased jobs lost their Redis payload in this window. This only happens when Redis evicts or loses data — check the Health page.
                </Typography>
              </CardContent>
            </Card>
          ) : null}

          <Grid container spacing={2} sx={{ mb: 2 }}>
            <Grid size={12}>
              <Card variant="outlined">
                <CardHeader title="Throughput" subheader={`Bucket size ${fmtDuration(data.bucket_sec * 1000)}`} slotProps={{ title: { variant: 'h6' } }} />
                <CardContent sx={{ pt: 0 }}>
                  <ThroughputChart series={data.series} bucketSec={data.bucket_sec} height={300} />
                </CardContent>
              </Card>
            </Grid>
            <Grid size={{ xs: 12, md: 7 }}>
              <Card variant="outlined" sx={{ height: '100%' }}>
                <CardHeader title="Average execution time" slotProps={{ title: { variant: 'h6' } }} />
                <CardContent sx={{ pt: 0 }}>
                  <LatencyChart series={data.series} />
                </CardContent>
              </Card>
            </Grid>
            <Grid size={{ xs: 12, md: 5 }}>
              <Card variant="outlined" sx={{ height: '100%' }}>
                <CardHeader title="Latency distribution" subheader={`${fmtNum(data.latency.count ?? 0)} samples`} slotProps={{ title: { variant: 'h6' } }} />
                <CardContent sx={{ pt: 0 }}>
                  <LatencyHistogram latency={data.latency} />
                </CardContent>
              </Card>
            </Grid>
          </Grid>

          <Grid container spacing={2} sx={{ mb: 2 }}>
            <Grid size={12}>
              <Typography variant="h6" sx={{ mt: 1 }}>
                Fairness &amp; Tenant Throughput
              </Typography>
              <Typography variant="body2" color="text.secondary">
                Weighted Fair Queuing (WFQ) distribution across tenants. Jain&apos;s Fairness Index measures how closely actual weighted share matches configured tenant weights (100% = perfectly fair).
              </Typography>
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile
                label="Throughput fairness (Jain)"
                value={data.fairness?.jain_throughput != null ? fmtPct(data.fairness.jain_throughput) : '—'}
                caption="Weight-normalized execution fairness"
                icon={<BalanceRoundedIcon />}
                tone={data.fairness?.jain_throughput != null && data.fairness.jain_throughput < 0.7 ? 'warning' : 'success'}
              />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile
                label="CPU time fairness (Jain)"
                value={data.fairness?.jain_cpu != null ? fmtPct(data.fairness.jain_cpu) : '—'}
                caption="Weight-normalized worker time fairness"
                icon={<MemoryRoundedIcon />}
                tone="info"
              />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile
                label="Active tenants"
                value={fmtNum(data.fairness?.active_tenants ?? 0)}
                caption={`${fmtNum(data.fairness?.paused_tenants ?? 0)} paused · ${fmtNum(data.fairness?.total_tenant_jobs ?? 0)} tenant jobs`}
                icon={<GroupsRoundedIcon />}
                tone="secondary"
              />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile
                label="Top tenant share"
                value={data.fairness?.top_share_pct != null ? `${data.fairness.top_share_pct.toFixed(1)}%` : '—'}
                caption={data.fairness?.top_tenant ? `Busiest: ${data.fairness.top_tenant}` : 'No tenant traffic'}
                icon={<PieChartOutlineRoundedIcon />}
              />
            </Grid>
            <Grid size={{ xs: 12, md: 7 }}>
              <Card variant="outlined" sx={{ height: '100%' }}>
                <CardHeader
                  title="Throughput per tenant"
                  subheader={`Top tenants · bucket size ${fmtDuration(data.bucket_sec * 1000)}`}
                  slotProps={{ title: { variant: 'h6' } }}
                />
                <CardContent sx={{ pt: 0 }}>
                  <TenantThroughputChart series={data.series} tenantSeries={data.tenant_series ?? []} bucketSec={data.bucket_sec} height={260} />
                </CardContent>
              </Card>
            </Grid>
            <Grid size={{ xs: 12, md: 5 }}>
              <Card variant="outlined" sx={{ height: '100%' }}>
                <CardHeader
                  title="Actual vs expected fair share"
                  subheader="Throughput % & CPU time % vs WFQ weight share %"
                  slotProps={{ title: { variant: 'h6' } }}
                />
                <CardContent sx={{ pt: 0 }}>
                  <TenantFairShareChart rows={data.by_tenant ?? []} height={260} />
                </CardContent>
              </Card>
            </Grid>
          </Grid>

          <Card variant="outlined">
            <Tabs value={tab} onChange={(_, v) => setTab(v)} sx={{ px: 2, borderBottom: 1, borderColor: 'divider' }}>
              <Tab label={`By job type (${data.by_type.length})`} />
              <Tab label={`By queue (${data.by_queue.length})`} />
              <Tab label={`By tenant (${(data.by_tenant ?? []).length})`} />
            </Tabs>
            {tab === 0 ? (
              <PerfTable rows={data.by_type} label="Job type" />
            ) : tab === 1 ? (
              <PerfTable rows={data.by_queue} label="Queue" />
            ) : (
              <TenantPerfTable rows={data.by_tenant ?? []} />
            )}
          </Card>
        </>
      )}
    </>
  )
}
