import { useMemo, useState } from 'react'
import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import MenuItem from '@mui/material/MenuItem'
import Stack from '@mui/material/Stack'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import TextField from '@mui/material/TextField'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'
import { BarChart } from '@mui/x-charts/BarChart'
import PlayCircleOutlineIcon from '@mui/icons-material/PlayCircleOutlined'
import TimerOutlinedIcon from '@mui/icons-material/TimerOutlined'
import DnsOutlinedIcon from '@mui/icons-material/DnsOutlined'
import type { Busy } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtDuration, fmtIn, fmtNum, truncate } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { CopyId, ErrorBanner, RuntimeChip } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'
import { MonoLink, monoSx } from '../components/MonoLink'
import { TenantChip } from '../components/TenantChip'

function TopBars({ data, color, label }: { data: Record<string, number>; color: string; label: string }) {
  const rows = Object.entries(data)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 8)
  if (!rows.length) {
    return (
      <Typography variant="body2" color="text.secondary" sx={{ py: 6, textAlign: 'center' }}>
        Nothing running.
      </Typography>
    )
  }
  return (
    <BarChart
      layout="horizontal"
      height={Math.max(120, rows.length * 34 + 30)}
      margin={{ left: 8, right: 24, top: 8, bottom: 8 }}
      yAxis={[{ data: rows.map(([k]) => truncate(k, 26)), scaleType: 'band', width: 150 }]}
      xAxis={[{ valueFormatter: (v: number | null) => fmtNum(v ?? 0) }]}
      series={[{ data: rows.map(([, v]) => v), label, color }]}
      borderRadius={4}
      hideLegend
      grid={{ vertical: true }}
    />
  )
}

export function BusyPage() {
  const { data, error, loading } = usePoll<Busy>('/api/busy')
  const theme = useTheme()
  const [queue, setQueue] = useState('')
  const jobs = useMemo(() => (data?.jobs || []).filter((j) => !queue || (j.lane ? `fair:${j.lane}` : j.q) === queue), [data, queue])

  if (loading) return <LoadingBlock />
  if (!data) return <ErrorBanner error={error} />
  const longest = data.jobs[0]?.running_ms
  const now = Date.now()

  return (
    <>
      <PageHeader title="Running" subtitle="Jobs currently leased by a worker. If a worker dies, its leases expire and the jobs are retried automatically — never dropped." />
      <ErrorBanner error={error} />
      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, sm: 4 }}>
          <StatTile label="Running now" value={fmtNum(data.total)} caption={data.truncated ? 'Breakdown sampled from the first 20,000 leases' : `across ${Object.keys(data.by_queue).length} queues`} icon={<PlayCircleOutlineIcon />} tone="success" />
        </Grid>
        <Grid size={{ xs: 12, sm: 4 }}>
          <StatTile label="Longest running" value={fmtDuration(longest)} caption={data.jobs[0]?.type || '—'} icon={<TimerOutlinedIcon />} tone={longest && longest > 300000 ? 'warning' : 'info'} />
        </Grid>
        <Grid size={{ xs: 12, sm: 4 }}>
          <StatTile label="Active workers" value={fmtNum(Object.keys(data.by_worker).length)} caption="with at least one job" icon={<DnsOutlinedIcon />} to="/processes" />
        </Grid>
      </Grid>
      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, md: 4 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="By queue" slotProps={{ title: { variant: 'subtitle1' } }} />
            <CardContent sx={{ pt: 0 }}>
              <TopBars data={data.by_queue} color={theme.palette.success.main} label="Running" />
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, md: 4 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="By job type" slotProps={{ title: { variant: 'subtitle1' } }} />
            <CardContent sx={{ pt: 0 }}>
              <TopBars data={data.by_type} color={theme.palette.primary.main} label="Running" />
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, md: 4 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="By worker" slotProps={{ title: { variant: 'subtitle1' } }} />
            <CardContent sx={{ pt: 0 }}>
              <TopBars data={data.by_worker} color={theme.palette.info.main} label="Running" />
            </CardContent>
          </Card>
        </Grid>
      </Grid>
      <Card variant="outlined">
        <Stack direction="row" sx={{ alignItems: 'center', p: 2 }} spacing={2}>
          <Typography variant="h6" sx={{ flex: 1 }}>
            Longest running jobs
          </Typography>
          <TextField select label="Queue" value={queue} onChange={(e) => setQueue(e.target.value)} sx={{ minWidth: 200 }}>
            <MenuItem value="">All queues</MenuItem>
            {Object.keys(data.by_queue).map((q) => (
              <MenuItem key={q} value={q}>
                {q}
              </MenuItem>
            ))}
          </TextField>
        </Stack>
        <TableContainer>
          <Table size="small">
            <TableHead>
              <TableRow>
                <TableCell>Job ID</TableCell>
                <TableCell>Type</TableCell>
                <TableCell>Queue</TableCell>
                <TableCell>Worker</TableCell>
                <TableCell>Tenant</TableCell>
                <TableCell>Batch</TableCell>
                <TableCell align="right">Attempt</TableCell>
                <TableCell align="right">Running for</TableCell>
                <TableCell align="right">Lease</TableCell>
              </TableRow>
            </TableHead>
            <TableBody>
              {jobs.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={9}>
                    <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                      No jobs running right now.
                    </Typography>
                  </TableCell>
                </TableRow>
              ) : null}
              {jobs.map((j) => {
                const leaseLeft = j.lease_expires_ms - now
                return (
                  <TableRow key={j.id} hover>
                    <TableCell>
                      <CopyId value={j.id} display={truncate(j.id, 24)} />
                    </TableCell>
                    <TableCell sx={monoSx}>{j.type || '—'}</TableCell>
                    <TableCell>
                      <Stack direction="row" spacing={0.75} sx={{ alignItems: 'center' }}>
                        <MonoLink to={`/queues/${encodeURIComponent(j.lane ? `fair:${j.lane}` : j.q)}`}>{j.lane ? `fair:${j.lane}` : j.q}</MonoLink>
                        <RuntimeChip runtime={j.rt} />
                      </Stack>
                    </TableCell>
                    <TableCell sx={{ ...monoSx, color: 'text.secondary' }}>
                      <Tooltip title={j.wid || ''}>
                        <span>{truncate(j.wid || '—', 30)}</span>
                      </Tooltip>
                    </TableCell>
                    <TableCell>
                      <TenantChip tenantId={j.tnt} />
                    </TableCell>
                    <TableCell>{j.bid ? <MonoLink to={`/batches/${j.bid}`}>{truncate(j.bid, 12)}</MonoLink> : '—'}</TableCell>
                    <TableCell align="right">
                      {j.att}/{j.max_att}
                    </TableCell>
                    <TableCell align="right" sx={{ fontWeight: 500 }}>
                      {fmtDuration(j.running_ms)}
                    </TableCell>
                    <TableCell align="right">
                      {leaseLeft < 0 ? <Chip size="small" color="warning" label="expired — reclaiming" /> : <Typography variant="caption" color="text.secondary">{fmtIn(j.lease_expires_ms)}</Typography>}
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        </TableContainer>
        {data.total > jobs.length && !queue ? (
          <Box sx={{ p: 1.5, textAlign: 'center' }}>
            <Typography variant="caption" color="text.secondary">
              Showing the {jobs.length} longest-running of {fmtNum(data.total)} jobs
            </Typography>
          </Box>
        ) : null}
      </Card>
    </>
  )
}
