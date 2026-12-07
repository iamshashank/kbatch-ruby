import Box from '@mui/material/Box'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'
import { LineChart } from '@mui/x-charts/LineChart'
import { BarChart } from '@mui/x-charts/BarChart'
import { SparkLineChart } from '@mui/x-charts/SparkLineChart'
import type { PerfPoint, Latency } from '../api/client'
import { fmtClock, fmtDuration, fmtNum } from '../lib/format'

function Empty({ height, message }: { height: number; message: string }) {
  return (
    <Box sx={{ height, display: 'grid', placeItems: 'center' }}>
      <Typography variant="body2" color="text.secondary">
        {message}
      </Typography>
    </Box>
  )
}

/** Stacked area of executions per bucket: succeeded / retried / dead-lettered. */
export function ThroughputChart({ series, bucketSec, height = 260 }: { series: PerfPoint[]; bucketSec: number; height?: number }) {
  const theme = useTheme()
  const has = series.some((p) => p.ok + p.retry + p.dlt + p.ingested > 0)
  if (!has) return <Empty height={height} message="No jobs executed in this window yet." />
  const x = series.map((p) => new Date(p.t_ms))
  const per = bucketSec > 60 ? ` per ${fmtDuration(bucketSec * 1000)}` : ' per minute'
  return (
    <LineChart
      height={height}
      margin={{ left: 8, right: 16, top: 16, bottom: 8 }}
      xAxis={[{ data: x, scaleType: 'time', valueFormatter: (d: Date) => fmtClock(d.getTime()), tickNumber: 6 }]}
      yAxis={[{ width: 52, valueFormatter: (v: number | null) => fmtNum(v ?? 0) }]}
      series={[
        { id: 'ok', label: `Succeeded${per}`, data: series.map((p) => p.ok), area: true, stack: 'exec', showMark: false, curve: 'monotoneX', color: theme.palette.success.main },
        { id: 'retry', label: `Retried${per}`, data: series.map((p) => p.retry), area: true, stack: 'exec', showMark: false, curve: 'monotoneX', color: theme.palette.warning.main },
        { id: 'dlt', label: `Dead-lettered${per}`, data: series.map((p) => p.dlt), area: true, stack: 'exec', showMark: false, curve: 'monotoneX', color: theme.palette.error.main },
        { id: 'ingested', label: `Ingested from Kafka${per}`, data: series.map((p) => p.ingested), showMark: false, curve: 'monotoneX', color: theme.palette.primary.main },
      ]}
      grid={{ horizontal: true }}
      sx={{ '& .MuiAreaElement-root': { fillOpacity: 0.28 }, '& .MuiLineElement-series-ingested': { strokeDasharray: '5 4' } }}
    />
  )
}

export function LatencyChart({ series, height = 220 }: { series: PerfPoint[]; height?: number }) {
  const theme = useTheme()
  if (!series.some((p) => p.avg_ms != null)) return <Empty height={height} message="No latency samples yet." />
  return (
    <LineChart
      height={height}
      margin={{ left: 8, right: 16, top: 16, bottom: 8 }}
      xAxis={[{ data: series.map((p) => new Date(p.t_ms)), scaleType: 'time', valueFormatter: (d: Date) => fmtClock(d.getTime()), tickNumber: 6 }]}
      yAxis={[{ width: 60, valueFormatter: (v: number | null) => fmtDuration(v ?? 0) }]}
      series={[
        {
          id: 'avg',
          label: 'Average execution time',
          data: series.map((p) => p.avg_ms),
          connectNulls: true,
          showMark: false,
          curve: 'monotoneX',
          area: true,
          color: theme.palette.info.main,
          valueFormatter: (v: number | null) => (v == null ? '—' : fmtDuration(v)),
        },
      ]}
      grid={{ horizontal: true }}
      hideLegend
      sx={{ '& .MuiAreaElement-root': { fillOpacity: 0.15 } }}
    />
  )
}

const BUCKET_LABEL: Record<string, string> = {
  '10': '≤10ms', '50': '≤50ms', '100': '≤100ms', '250': '≤250ms', '500': '≤500ms', '1000': '≤1s',
  '2500': '≤2.5s', '5000': '≤5s', '10000': '≤10s', '30000': '≤30s', '60000': '≤1m', '300000': '≤5m', inf: '>5m',
}

export function LatencyHistogram({ latency, height = 220 }: { latency: Latency; height?: number }) {
  const theme = useTheme()
  if (!latency.histogram.length) return <Empty height={height} message="No latency samples yet." />
  return (
    <BarChart
      height={height}
      margin={{ left: 8, right: 8, top: 16, bottom: 8 }}
      xAxis={[{ data: latency.histogram.map((h) => BUCKET_LABEL[h.le] || h.le), scaleType: 'band', tickLabelStyle: { fontSize: 11 } }]}
      yAxis={[{ width: 48, valueFormatter: (v: number | null) => fmtNum(v ?? 0) }]}
      series={[{ data: latency.histogram.map((h) => h.count), label: 'Jobs', color: theme.palette.primary.main }]}
      borderRadius={4}
      grid={{ horizontal: true }}
      hideLegend
    />
  )
}

export function MiniSpark({ data, tone = 'primary', width = 120 }: { data: number[]; tone?: 'primary' | 'success' | 'error' | 'warning'; width?: number }) {
  const theme = useTheme()
  if (!data.length || !data.some((v) => v > 0)) return <Box sx={{ width, height: 28, display: 'flex', alignItems: 'center' }}><Box sx={{ width: '100%', height: '1px', bgcolor: 'divider' }} /></Box>
  return (
    <Box sx={{ width }}>
      <SparkLineChart data={data} height={28} curve="natural" area color={theme.palette[tone].main} />
    </Box>
  )
}
