import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import Link from '@mui/material/Link'
import Stack from '@mui/material/Stack'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'
import { Gauge, gaugeClasses } from '@mui/x-charts/Gauge'
import SpeedRoundedIcon from '@mui/icons-material/SpeedRounded'
import TaskAltRoundedIcon from '@mui/icons-material/TaskAltRounded'
import TimerOutlinedIcon from '@mui/icons-material/TimerOutlined'
import ReportGmailerrorredRoundedIcon from '@mui/icons-material/ReportGmailerrorredRounded'
import InventoryRoundedIcon from '@mui/icons-material/InventoryRounded'
import PauseCircleOutlineRoundedIcon from '@mui/icons-material/PauseCircleOutlineRounded'
import { Link as RouterLink } from 'react-router-dom'
import type { Overview } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtDuration, fmtNum, fmtPct } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { PipelineFlow } from '../components/PipelineFlow'
import { ThroughputChart } from '../components/Charts'
import { ErrorBanner, HealthChecks } from '../components/Common'
import { JobsLeftBar, useStageColors } from '../components/JobsLeftBar'
import { LoadingBlock } from '../components/LoadingBlock'

export function DashboardPage() {
  const { data, error, loading } = usePoll<Overview>('/api/overview')
  const theme = useTheme()
  const colors = useStageColors()
  if (loading) return <LoadingBlock />
  if (!data) return <ErrorBanner error={error} />

  const t = data.throughput.totals
  const executed = Number(t.executed || 0)
  const series = data.throughput.series
  const recent = series.slice(-6)
  const current = recent[recent.length - 1]
  const currentFraction = current ? Math.min(1, Math.max(0.05, (Date.now() - current.t_ms) / 60_000)) : 1
  const recentMinutes = Math.max(0, recent.length - 1) + currentFraction
  const perMin = Math.round(recent.reduce((s, p) => s + p.ok + p.retry + p.dlt, 0) / recentMinutes)
  const util = data.workers.total_slots ? (data.workers.busy_slots / data.workers.total_slots) * 100 : 0

  return (
    <>
      <PageHeader
        title="Dashboard"
        subtitle={`Every unfinished job, where it is right now, and how fast work is moving. Snapshot ${fmtAgo(data.updated_ms)}.`}
      />
      <ErrorBanner error={error} />

      <Card variant="outlined" sx={{ mb: 2 }}>
        <CardHeader
          title="Pipeline"
          subheader="Each stage is durable storage; together they account for every job not yet finished."
          action={
            <Box sx={{ textAlign: 'right', pr: 1 }}>
              <Typography variant="caption" color="text.secondary">
                Jobs left
              </Typography>
              <Typography variant="h4" sx={{ lineHeight: 1, fontVariantNumeric: 'tabular-nums' }}>
                {fmtNum(data.census.jobs_left)}
              </Typography>
            </Box>
          }
          slotProps={{ title: { variant: 'h6' } }}
        />
        <CardContent sx={{ pt: 0 }}>
          <PipelineFlow census={data.census} />
        </CardContent>
      </Card>

      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, sm: 6, lg: 2.4 }}>
          <StatTile label="Throughput" value={`${fmtNum(perMin)}/min`} caption={`5-min rolling · ${fmtNum(executed)} in the last hour`} icon={<SpeedRoundedIcon />} spark={series.map((p) => p.ok + p.retry + p.dlt)} to="/performance" />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, lg: 2.4 }}>
          <StatTile
            label="Success rate (1h)"
            value={executed ? fmtPct(1 - Number(t.error_rate || 0)) : '—'}
            caption={`${fmtNum(Number(t.retry || 0))} retried · ${fmtNum(Number(t.dlt || 0))} dead`}
            icon={<TaskAltRoundedIcon />}
            tone={Number(t.error_rate || 0) > 0.05 ? 'warning' : 'success'}
            spark={series.map((p) => p.ok)}
          />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, lg: 2.4 }}>
          <StatTile
            label="Latency p95 (1h)"
            value={data.throughput.latency.p95 != null ? `≤ ${fmtDuration(data.throughput.latency.p95)}` : '—'}
            caption={`avg ${fmtDuration(t.avg_ms as number | null)} · p50 ≤ ${fmtDuration(data.throughput.latency.p50)}`}
            icon={<TimerOutlinedIcon />}
            tone="info"
            spark={series.map((p) => p.avg_ms ?? 0)}
            to="/performance"
          />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, lg: 2.4 }}>
          <StatTile label="Dead letter" value={fmtNum(data.census.dead)} caption="Replayable from the dead letter page" icon={<ReportGmailerrorredRoundedIcon />} tone={data.census.dead ? 'error' : 'secondary'} to="/dead" />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, lg: 2.4 }}>
          <StatTile
            label="Batches running"
            value={fmtNum(Number(data.batch_counts.running || 0))}
            caption={`${fmtNum(Number(data.batch_counts.success || 0))} succeeded · ${fmtNum(Number(data.batch_counts.complete || 0))} with failures`}
            icon={<InventoryRoundedIcon />}
            tone="primary"
            to="/batches"
          />
        </Grid>
      </Grid>

      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, lg: 8 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="Throughput" subheader="Last hour, per minute" slotProps={{ title: { variant: 'h6' } }} action={<Button component={RouterLink} to="/performance" size="small">Details</Button>} />
            <CardContent sx={{ pt: 0 }}>
              <ThroughputChart series={series} bucketSec={data.throughput.bucket_sec} height={280} />
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, lg: 4 }}>
          <Stack spacing={2} sx={{ height: '100%' }}>
            <Card variant="outlined">
              <CardHeader title="Worker capacity" subheader={`${data.workers.count} workers · ${data.control_pods} control pods`} slotProps={{ title: { variant: 'h6' } }} action={<Button component={RouterLink} to="/processes" size="small">Processes</Button>} />
              <CardContent sx={{ pt: 0, display: 'flex', alignItems: 'center', gap: 2 }}>
                <Gauge
                  width={140}
                  height={110}
                  value={Math.round(util)}
                  startAngle={-110}
                  endAngle={110}
                  innerRadius="72%"
                  cornerRadius="50%"
                  text={({ value }) => `${value}%`}
                  sx={{
                    [`& .${gaugeClasses.valueArc}`]: { fill: util > 90 ? theme.palette.warning.main : theme.palette.primary.main },
                    [`& .${gaugeClasses.valueText}`]: { fontSize: 22 },
                  }}
                />
                <Stack spacing={0.5}>
                  <Typography variant="body2">
                    <b>{fmtNum(data.workers.busy_slots)}</b> of {fmtNum(data.workers.total_slots)} slots busy
                  </Typography>
                  {Object.entries(data.workers.by_runtime).map(([rt, n]) => (
                    <Typography key={rt} variant="caption" color="text.secondary">
                      {n} {rt === 'go' ? 'Go' : 'Ruby'} worker{n === 1 ? '' : 's'}
                    </Typography>
                  ))}
                  {data.workers.count === 0 ? (
                    <Chip size="small" color="warning" label="No workers online" />
                  ) : null}
                </Stack>
              </CardContent>
            </Card>
            <Card variant="outlined" sx={{ flex: 1 }}>
              <CardHeader title="Health" slotProps={{ title: { variant: 'h6' } }} action={<Button component={RouterLink} to="/health" size="small">All checks</Button>} />
              <CardContent sx={{ pt: 0 }}>
                <HealthChecks checks={data.checks.filter((c) => c.level !== 'info').slice(0, 4)} dense />
              </CardContent>
            </Card>
          </Stack>
        </Grid>
      </Grid>

      <Card variant="outlined">
        <CardHeader title="Busiest queues" slotProps={{ title: { variant: 'h6' } }} action={<Button component={RouterLink} to="/queues" size="small">All queues</Button>} />
        <Table size="small">
          <TableHead>
            <TableRow>
              <TableCell>Queue</TableCell>
              <TableCell align="right">Jobs left</TableCell>
              <TableCell sx={{ width: '35%' }}>Where they are</TableCell>
              <TableCell align="right">Running</TableCell>
              <TableCell align="right">Processed (15m)</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {data.queues.length === 0 ? (
              <TableRow>
                <TableCell colSpan={5}>
                  <Typography variant="body2" color="text.secondary" sx={{ py: 2, textAlign: 'center' }}>
                    No queues have seen traffic yet.
                  </Typography>
                </TableCell>
              </TableRow>
            ) : null}
            {data.queues.map((q) => (
              <TableRow key={q.name} hover>
                <TableCell>
                  <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                    <Link component={RouterLink} to={`/queues/${encodeURIComponent(q.name)}`} underline="hover" sx={{ fontWeight: 500 }}>
                      {q.name}
                    </Link>
                    {q.paused ? <Chip size="small" icon={<PauseCircleOutlineRoundedIcon />} label="Paused" color="warning" variant="outlined" sx={{ height: 20 }} /> : null}
                  </Stack>
                </TableCell>
                <TableCell align="right" sx={{ fontVariantNumeric: 'tabular-nums' }}>
                  {fmtNum(q.jobs_left)}
                </TableCell>
                <TableCell>
                  <JobsLeftBar
                    segments={[
                      { key: 'k', label: 'In Kafka', value: q.kafka_backlog, color: colors.kafka },
                      { key: 'r', label: 'Ready', value: q.ready, color: colors.ready },
                      { key: 'x', label: 'Running', value: q.running, color: colors.running },
                      { key: 's', label: 'Scheduled', value: q.scheduled, color: colors.scheduled },
                      { key: 't', label: 'Retrying', value: q.retries, color: colors.retries },
                    ]}
                  />
                </TableCell>
                <TableCell align="right">{fmtNum(q.running)}</TableCell>
                <TableCell align="right">{fmtNum(q.perf.executed)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </Card>
    </>
  )
}
