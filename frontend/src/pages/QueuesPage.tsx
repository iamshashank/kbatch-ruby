import { useMemo, useState } from 'react'
import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import IconButton from '@mui/material/IconButton'
import InputAdornment from '@mui/material/InputAdornment'
import Link from '@mui/material/Link'
import Menu from '@mui/material/Menu'
import MenuItem from '@mui/material/MenuItem'
import ListItemIcon from '@mui/material/ListItemIcon'
import Stack from '@mui/material/Stack'
import Switch from '@mui/material/Switch'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import TextField from '@mui/material/TextField'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import MoreVertIcon from '@mui/icons-material/MoreVert'
import SearchRoundedIcon from '@mui/icons-material/SearchRounded'
import VisibilityOutlinedIcon from '@mui/icons-material/VisibilityOutlined'
import DeleteSweepOutlinedIcon from '@mui/icons-material/DeleteSweepOutlined'
import ViewListOutlinedIcon from '@mui/icons-material/ViewListOutlined'
import PauseCircleOutlineRoundedIcon from '@mui/icons-material/PauseCircleOutlineRounded'
import HourglassBottomRoundedIcon from '@mui/icons-material/HourglassBottomRounded'
import WarningAmberRoundedIcon from '@mui/icons-material/WarningAmberRounded'
import { Link as RouterLink, useNavigate } from 'react-router-dom'
import type { Queue } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtDuration, fmtNum, fmtPct } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { ErrorBanner, RuntimeChip } from '../components/Common'
import { JobsLeftBar, useStageColors } from '../components/JobsLeftBar'
import { MiniSpark } from '../components/Charts'
import { LoadingBlock } from '../components/LoadingBlock'
import { useQueueActions } from './queueActions'

export function QueuesPage() {
  const { data, error, loading, refresh } = usePoll<{ queues: Queue[] }>('/api/queues')
  const [filter, setFilter] = useState('')
  const [menu, setMenu] = useState<{ el: HTMLElement; q: Queue } | null>(null)
  const colors = useStageColors()
  const navigate = useNavigate()
  const { setPaused, purge } = useQueueActions(() => void refresh())

  const queues = useMemo(() => (data?.queues || []).filter((q) => q.name.toLowerCase().includes(filter.toLowerCase())), [data, filter])
  const all = data?.queues || []
  const totalLeft = all.reduce((a, q) => a + q.jobs_left, 0)
  const paused = all.filter((q) => q.paused).length
  const warnings = all.filter((q) => (q.topic.warnings || []).length > 0 || q.expired > 0).length

  return (
    <>
      <PageHeader title="Queues" subtitle="Live depth of every queue across Kafka and Redis. Pausing a queue stops checkout immediately; its jobs stay safely queued." />
      <ErrorBanner error={error} />
      {loading ? (
        <LoadingBlock />
      ) : (
        <>
          <Grid container spacing={2} sx={{ mb: 2 }}>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile label="Queues" value={fmtNum(all.length)} caption={`${all.filter((q) => q.kind === 'fair').length} fair-share lanes`} icon={<ViewListOutlinedIcon />} />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile label="Jobs left" value={fmtNum(totalLeft)} caption="Kafka + ready + running + scheduled + retries" icon={<HourglassBottomRoundedIcon />} tone="info" />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile label="Paused" value={fmtNum(paused)} caption={paused ? 'Backlog accumulates durably in Kafka' : 'All queues processing'} icon={<PauseCircleOutlineRoundedIcon />} tone={paused ? 'warning' : 'success'} />
            </Grid>
            <Grid size={{ xs: 12, sm: 6, md: 3 }}>
              <StatTile label="Topic warnings" value={fmtNum(warnings)} caption="Retention / replication / expired records" icon={<WarningAmberRoundedIcon />} tone={warnings ? 'warning' : 'success'} to="/kafka" />
            </Grid>
          </Grid>

          <Card variant="outlined">
            <Box sx={{ p: 2, display: 'flex', gap: 2, alignItems: 'center', flexWrap: 'wrap' }}>
              <TextField
                placeholder="Filter queues"
                value={filter}
                onChange={(e) => setFilter(e.target.value)}
                sx={{ width: 280 }}
                slotProps={{ input: { startAdornment: <InputAdornment position="start"><SearchRoundedIcon fontSize="small" /></InputAdornment> } }}
              />
              <Box sx={{ flex: 1 }} />
              <JobsLeftBar
                showLegend
                height={0}
                segments={[
                  { key: 'k', label: 'In Kafka', value: all.reduce((a, q) => a + q.kafka_backlog, 0), color: colors.kafka },
                  { key: 'r', label: 'Ready', value: all.reduce((a, q) => a + q.ready, 0), color: colors.ready },
                  { key: 'x', label: 'Running', value: all.reduce((a, q) => a + q.running, 0), color: colors.running },
                  { key: 's', label: 'Scheduled', value: all.reduce((a, q) => a + q.scheduled, 0), color: colors.scheduled },
                  { key: 't', label: 'Retrying', value: all.reduce((a, q) => a + q.retries, 0), color: colors.retries },
                ]}
              />
            </Box>
            <TableContainer>
              <Table size="small">
                <TableHead>
                  <TableRow>
                    <TableCell>Queue</TableCell>
                    <TableCell>Processing</TableCell>
                    <TableCell align="right">Jobs left</TableCell>
                    <TableCell sx={{ minWidth: 180 }}>Breakdown</TableCell>
                    <TableCell align="right">In Kafka</TableCell>
                    <TableCell align="right">Ready</TableCell>
                    <TableCell align="right">Running</TableCell>
                    <TableCell align="right">Scheduled</TableCell>
                    <TableCell align="right">Retries</TableCell>
                    <TableCell>Throughput (15m)</TableCell>
                    <TableCell align="right">Avg time</TableCell>
                    <TableCell align="right">Errors</TableCell>
                    <TableCell />
                  </TableRow>
                </TableHead>
                <TableBody>
                  {queues.length === 0 ? (
                    <TableRow>
                      <TableCell colSpan={13}>
                        <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                          {all.length ? 'No queues match the filter.' : 'No queues yet. Queues appear as soon as a job is enqueued.'}
                        </Typography>
                      </TableCell>
                    </TableRow>
                  ) : null}
                  {queues.map((q) => {
                    const warn = [...(q.topic.warnings || []), ...(q.expired ? [`${q.expired} records expired before ingestion`] : [])]
                    return (
                      <TableRow key={q.name} hover sx={{ cursor: 'pointer', opacity: q.paused ? 0.85 : 1 }} onClick={() => navigate(`/queues/${encodeURIComponent(q.name)}`)}>
                        <TableCell>
                          <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                            <Link component={RouterLink} to={`/queues/${encodeURIComponent(q.name)}`} underline="hover" sx={{ fontWeight: 500 }} onClick={(e) => e.stopPropagation()}>
                              {q.name}
                            </Link>
                            {q.kind === 'fair' ? <Chip size="small" label={`${q.tenants ?? 0} tenants`} variant="outlined" sx={{ height: 20 }} /> : null}
                            {q.runtimes.map((rt) => (
                              <RuntimeChip key={rt} runtime={rt} />
                            ))}
                            {warn.length ? (
                              <Tooltip title={warn.join(' · ')}>
                                <WarningAmberRoundedIcon color="warning" sx={{ fontSize: 18 }} />
                              </Tooltip>
                            ) : null}
                          </Stack>
                        </TableCell>
                        <TableCell onClick={(e) => e.stopPropagation()}>
                          <Tooltip title={q.paused ? 'Paused — click to resume' : 'Running — click to pause'}>
                            <Stack direction="row" sx={{ alignItems: 'center' }}>
                              <Switch size="small" checked={!q.paused} color="success" onChange={(_, on) => void setPaused(q, !on)} />
                              <Typography variant="caption" color={q.paused ? 'warning.main' : 'success.main'} sx={{ fontWeight: 500 }}>
                                {q.paused ? 'Paused' : 'Active'}
                              </Typography>
                            </Stack>
                          </Tooltip>
                        </TableCell>
                        <TableCell align="right" sx={{ fontWeight: 500, fontVariantNumeric: 'tabular-nums' }}>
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
                        <TableCell align="right">{fmtNum(q.kafka_backlog)}</TableCell>
                        <TableCell align="right">{fmtNum(q.ready)}</TableCell>
                        <TableCell align="right">{fmtNum(q.running)}</TableCell>
                        <TableCell align="right">{fmtNum(q.scheduled)}</TableCell>
                        <TableCell align="right">{fmtNum(q.retries)}</TableCell>
                        <TableCell>
                          <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
                            <MiniSpark data={q.perf.spark} width={90} tone={q.perf.error_rate > 0.05 ? 'error' : 'primary'} />
                            <Typography variant="caption" color="text.secondary" sx={{ minWidth: 48 }}>
                              {fmtNum(q.perf.executed)}
                            </Typography>
                          </Stack>
                        </TableCell>
                        <TableCell align="right">{fmtDuration(q.perf.avg_ms)}</TableCell>
                        <TableCell align="right" sx={{ color: q.perf.error_rate > 0.05 ? 'error.main' : 'text.secondary' }}>
                          {q.perf.executed ? fmtPct(q.perf.error_rate) : '—'}
                        </TableCell>
                        <TableCell align="right" onClick={(e) => e.stopPropagation()}>
                          <IconButton size="small" onClick={(e) => setMenu({ el: e.currentTarget, q })}>
                            <MoreVertIcon fontSize="small" />
                          </IconButton>
                        </TableCell>
                      </TableRow>
                    )
                  })}
                </TableBody>
              </Table>
            </TableContainer>
          </Card>
          <Menu anchorEl={menu?.el} open={!!menu} onClose={() => setMenu(null)}>
            <MenuItem
              onClick={() => {
                if (menu) navigate(`/queues/${encodeURIComponent(menu.q.name)}`)
                setMenu(null)
              }}
            >
              <ListItemIcon>
                <VisibilityOutlinedIcon fontSize="small" />
              </ListItemIcon>
              View jobs
            </MenuItem>
            <MenuItem
              disabled={menu?.q.kind === 'fair' || !menu?.q.ready}
              onClick={() => {
                const q = menu?.q
                setMenu(null)
                if (q) void purge(q)
              }}
              sx={{ color: 'error.main' }}
            >
              <ListItemIcon>
                <DeleteSweepOutlinedIcon fontSize="small" color="error" />
              </ListItemIcon>
              Purge to dead letter…
            </MenuItem>
          </Menu>
        </>
      )}
    </>
  )
}
