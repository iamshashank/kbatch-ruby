import Card from '@mui/material/Card'
import CardHeader from '@mui/material/CardHeader'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import LinearProgress from '@mui/material/LinearProgress'
import Stack from '@mui/material/Stack'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import Typography from '@mui/material/Typography'
import DnsOutlinedIcon from '@mui/icons-material/DnsOutlined'
import MemoryRoundedIcon from '@mui/icons-material/MemoryRounded'
import HubOutlinedIcon from '@mui/icons-material/HubOutlined'
import type { ControlPod, Worker } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtDuration, fmtNum, truncate } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { ErrorBanner, RuntimeChip } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'
import { monoSx } from '../components/MonoLink'

export function ProcessesPage() {
  const { data, error, loading } = usePoll<{ workers: Worker[]; control_pods: ControlPod[] }>('/api/processes')
  if (loading) return <LoadingBlock />
  if (!data) return <ErrorBanner error={error} />
  const busy = data.workers.reduce((a, w) => a + w.busy_slots, 0)
  const total = data.workers.reduce((a, w) => a + w.total_slots, 0)
  const now = Date.now()

  return (
    <>
      <PageHeader title="Processes" subtitle="Live heartbeats from worker and control-plane processes. A process that stops heartbeating disappears within 60 seconds and its leased jobs are reclaimed." />
      <ErrorBanner error={error} />
      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, sm: 4 }}>
          <StatTile label="Workers" value={fmtNum(data.workers.length)} caption={`${data.workers.filter((w) => w.runtime === 'go').length} Go · ${data.workers.filter((w) => w.runtime === 'ruby').length} Ruby`} icon={<DnsOutlinedIcon />} />
        </Grid>
        <Grid size={{ xs: 12, sm: 4 }}>
          <StatTile label="Slots busy" value={`${fmtNum(busy)} / ${fmtNum(total)}`} caption={total ? `${Math.round((busy / total) * 100)}% utilization` : 'No capacity online'} icon={<MemoryRoundedIcon />} tone={total && busy / total > 0.9 ? 'warning' : 'success'} />
        </Grid>
        <Grid size={{ xs: 12, sm: 4 }}>
          <StatTile label="Control pods" value={fmtNum(data.control_pods.length)} caption="Feeder, dispatcher, outbox, reclaimer, cron" icon={<HubOutlinedIcon />} tone={data.control_pods.length ? 'primary' : 'error'} />
        </Grid>
      </Grid>

      <Card variant="outlined" sx={{ mb: 2 }}>
        <CardHeader title="Workers" slotProps={{ title: { variant: 'h6' } }} />
        <TableContainer>
          <Table size="small">
            <TableHead>
              <TableRow>
                <TableCell>Worker</TableCell>
                <TableCell>Host</TableCell>
                <TableCell>Runtime</TableCell>
                <TableCell>Queues</TableCell>
                <TableCell sx={{ minWidth: 200 }}>Busy slots</TableCell>
                <TableCell align="right">Leased jobs</TableCell>
                <TableCell align="right">Memory</TableCell>
                <TableCell>Uptime</TableCell>
                <TableCell>Heartbeat</TableCell>
              </TableRow>
            </TableHead>
            <TableBody>
              {data.workers.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={9}>
                    <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                      No workers are running. Jobs stay queued until a worker starts.
                    </Typography>
                  </TableCell>
                </TableRow>
              ) : null}
              {data.workers.map((w) => {
                const pct = w.total_slots ? (w.busy_slots / w.total_slots) * 100 : 0
                const stale = now - w.updated_ms > 30000
                return (
                  <TableRow key={w.worker_id} hover>
                    <TableCell sx={monoSx} title={w.worker_id}>
                      {truncate(w.worker_id, 34)}
                      {w.quiet ? <Chip size="small" color="warning" label="quiet · draining" sx={{ ml: 1, height: 20 }} title="Not fetching new jobs (TSTP). In-flight jobs keep running; send TERM when busy reaches 0." /> : null}
                    </TableCell>
                    <TableCell>
                      {w.hostname || '—'}
                      {w.pid ? <Typography variant="caption" color="text.secondary"> · pid {w.pid}</Typography> : null}
                    </TableCell>
                    <TableCell>
                      <RuntimeChip runtime={w.runtime} />
                    </TableCell>
                    <TableCell>
                      <Stack direction="row" spacing={0.5} useFlexGap sx={{ flexWrap: 'wrap' }}>
                        {w.queues && w.queues.length ? w.queues.map((q) => <Chip key={q} size="small" variant="outlined" label={q} sx={{ height: 20 }} />) : <Typography variant="caption" color="text.secondary">all</Typography>}
                      </Stack>
                    </TableCell>
                    <TableCell>
                      <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                        <LinearProgress variant="determinate" value={pct} color={pct > 90 ? 'warning' : 'primary'} sx={{ flex: 1, height: 6, borderRadius: 3 }} />
                        <Typography variant="caption" sx={{ minWidth: 48, textAlign: 'right' }}>
                          {w.busy_slots}/{w.total_slots}
                        </Typography>
                      </Stack>
                    </TableCell>
                    <TableCell align="right">{fmtNum(w.running_jobs)}</TableCell>
                    <TableCell align="right">{w.rss_mb != null ? `${w.rss_mb} MB` : '—'}</TableCell>
                    <TableCell>{fmtDuration(now - w.started_ms)}</TableCell>
                    <TableCell>{stale ? <Chip size="small" color="warning" label={fmtAgo(w.updated_ms)} /> : fmtAgo(w.updated_ms)}</TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        </TableContainer>
      </Card>

      <Card variant="outlined">
        <CardHeader title="Control plane" subheader="Every loop is safe to run on several pods at once." slotProps={{ title: { variant: 'h6' } }} />
        <TableContainer>
          <Table size="small">
            <TableHead>
              <TableRow>
                <TableCell>Pod</TableCell>
                <TableCell>Host</TableCell>
                <TableCell>Uptime</TableCell>
                <TableCell>Heartbeat</TableCell>
              </TableRow>
            </TableHead>
            <TableBody>
              {data.control_pods.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={4}>
                    <Typography variant="body2" color="error" sx={{ py: 3, textAlign: 'center' }}>
                      No control plane is running — jobs are not being fed from Kafka or dispatched.
                    </Typography>
                  </TableCell>
                </TableRow>
              ) : null}
              {data.control_pods.map((c) => (
                <TableRow key={c.pod_id} hover>
                  <TableCell sx={monoSx}>{c.pod_id}</TableCell>
                  <TableCell>
                    {c.hostname || '—'}
                    {c.pid ? <Typography variant="caption" color="text.secondary"> · pid {c.pid}</Typography> : null}
                  </TableCell>
                  <TableCell>{fmtDuration(now - c.started_ms)}</TableCell>
                  <TableCell>{fmtAgo(c.updated_ms)}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </TableContainer>
      </Card>
    </>
  )
}
