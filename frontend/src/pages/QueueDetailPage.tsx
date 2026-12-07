import { useState } from 'react'
import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Chip from '@mui/material/Chip'
import Collapse from '@mui/material/Collapse'
import Grid from '@mui/material/Grid'
import IconButton from '@mui/material/IconButton'
import MenuItem from '@mui/material/MenuItem'
import Stack from '@mui/material/Stack'
import Tab from '@mui/material/Tab'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TablePagination from '@mui/material/TablePagination'
import TableRow from '@mui/material/TableRow'
import Tabs from '@mui/material/Tabs'
import TextField from '@mui/material/TextField'
import Typography from '@mui/material/Typography'
import Breadcrumbs from '@mui/material/Breadcrumbs'
import Link from '@mui/material/Link'
import KeyboardArrowDownIcon from '@mui/icons-material/KeyboardArrowDown'
import KeyboardArrowRightIcon from '@mui/icons-material/KeyboardArrowRight'
import PauseRoundedIcon from '@mui/icons-material/PauseRounded'
import PlayArrowRoundedIcon from '@mui/icons-material/PlayArrowRounded'
import DeleteSweepOutlinedIcon from '@mui/icons-material/DeleteSweepOutlined'
import { Link as RouterLink, useParams } from 'react-router-dom'
import type { QueueDetail, ReadyJob } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtDuration, fmtNum, fmtPct, fmtRetention, truncate } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { CopyId, ErrorBanner, JsonView, KV, RuntimeChip } from '../components/Common'
import { JobsLeftBar, useStageColors } from '../components/JobsLeftBar'
import { MiniSpark } from '../components/Charts'
import { LoadingBlock } from '../components/LoadingBlock'
import { MonoLink, monoSx } from '../components/MonoLink'
import { TenantChip } from '../components/TenantChip'
import { useQueueActions } from './queueActions'

function JobRow({ job, index }: { job: ReadyJob; index: number }) {
  const [open, setOpen] = useState(false)
  return (
    <>
      <TableRow hover onClick={() => setOpen((o) => !o)} sx={{ cursor: 'pointer', '& > td': { borderBottom: open ? 'none' : undefined } }}>
        <TableCell padding="checkbox">
          <IconButton size="small">{open ? <KeyboardArrowDownIcon fontSize="small" /> : <KeyboardArrowRightIcon fontSize="small" />}</IconButton>
        </TableCell>
        <TableCell sx={{ color: 'text.secondary' }}>{index + 1}</TableCell>
        <TableCell>
          <CopyId value={job.id} display={truncate(job.id, 28)} />
        </TableCell>
        <TableCell sx={monoSx}>{job.type || '—'}</TableCell>
        <TableCell sx={{ ...monoSx, color: 'text.secondary', maxWidth: 360, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
          {job.args ? truncate(JSON.stringify(job.args), 120) : '—'}
        </TableCell>
        <TableCell>
          <TenantChip tenantId={job.tenant} />
        </TableCell>
        <TableCell>{job.batch_id ? <MonoLink to={`/batches/${job.batch_id}`}>{truncate(job.batch_id, 14)}</MonoLink> : '—'}</TableCell>
        <TableCell align="right">
          {job.attempt}/{job.max_attempts}
        </TableCell>
        <TableCell>{fmtAgo(job.enqueued_at_ms)}</TableCell>
      </TableRow>
      <TableRow>
        <TableCell colSpan={9} sx={{ py: 0 }}>
          <Collapse in={open} unmountOnExit>
            <Box sx={{ py: 2 }}>
              <Grid container spacing={2}>
                <Grid size={{ xs: 12, md: 5 }}>
                  <KV
                    items={[
                      ['Job ID', <CopyId key="id" value={job.id} />],
                      ['Runtime', <RuntimeChip key="rt" runtime={job.runtime} />],
                      ['Queue', job.queue],
                      ['Fair lane', job.lane || '—'],
                      ['Expires', job.expire_at_ms ? fmtAgo(job.expire_at_ms) : 'never'],
                      ['Last error', job.last_error || '—'],
                    ]}
                  />
                </Grid>
                <Grid size={{ xs: 12, md: 7 }}>
                  <Typography variant="caption" color="text.secondary">
                    Arguments
                  </Typography>
                  <JsonView value={job.decoded ? job.args ?? {} : 'Payload could not be decoded'} maxHeight={240} />
                </Grid>
              </Grid>
            </Box>
          </Collapse>
        </TableCell>
      </TableRow>
    </>
  )
}

export function QueueDetailPage() {
  const { name = '' } = useParams()
  const [page, setPage] = useState(0)
  const [rows, setRows] = useState(25)
  const [tab, setTab] = useState(0)
  const [tenant, setTenant] = useState('')
  const colors = useStageColors()
  const path = `/api/queues/${encodeURIComponent(name)}?offset=${page * rows}&limit=${rows}${tenant ? `&tenant=${encodeURIComponent(tenant)}` : ''}`
  const { data: q, error, loading, refresh } = usePoll<QueueDetail>(path)
  const { setPaused, purge } = useQueueActions(() => void refresh())

  if (loading) return <LoadingBlock />
  if (!q) return <ErrorBanner error={error || 'Queue not found'} />

  const tenants = q.kind === 'fair' ? Array.from(new Set(q.lists.map((l) => l.tenant || ''))).filter(Boolean) : []

  return (
    <>
      <Breadcrumbs sx={{ mb: 1 }}>
        <Link component={RouterLink} to="/queues" underline="hover" color="inherit">
          Queues
        </Link>
        <Typography color="text.primary">{q.name}</Typography>
      </Breadcrumbs>
      <PageHeader
        title={q.name}
        subtitle={q.kind === 'fair' ? `Weighted fair-share lane across ${q.tenants ?? 0} tenants` : `Plain priority queue · ${q.runtimes.map((r) => (r === 'go' ? 'Go' : 'Ruby')).join(' + ') || 'no runtime yet'}`}
        actions={
          <Stack direction="row" spacing={1}>
            {q.paused ? (
              <Button variant="contained" color="success" startIcon={<PlayArrowRoundedIcon />} onClick={() => void setPaused(q, false)}>
                Resume
              </Button>
            ) : (
              <Button variant="outlined" color="warning" startIcon={<PauseRoundedIcon />} onClick={() => void setPaused(q, true)}>
                Pause
              </Button>
            )}
            {q.kind === 'plain' ? (
              <Button variant="outlined" color="error" startIcon={<DeleteSweepOutlinedIcon />} disabled={!q.ready} onClick={() => void purge(q)}>
                Purge
              </Button>
            ) : null}
          </Stack>
        }
      />
      <ErrorBanner error={error} />
      {q.paused ? (
        <Card variant="outlined" sx={{ mb: 2, borderColor: 'warning.main', bgcolor: 'action.hover' }}>
          <CardContent sx={{ py: 1.5, '&:last-child': { pb: 1.5 } }}>
            <Typography variant="body2">
              <b>Paused.</b> Workers are not picking up jobs from this queue. Running jobs finish normally; new jobs keep accumulating durably in Kafka
              {q.topic.retention_ms ? ` (retention ${fmtRetention(q.topic.retention_ms)})` : ''}.
            </Typography>
          </CardContent>
        </Card>
      ) : null}

      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, lg: 8 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title={`${fmtNum(q.jobs_left)} jobs left`} slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0 }}>
              <JobsLeftBar
                showLegend
                height={12}
                segments={[
                  { key: 'k', label: 'In Kafka', value: q.kafka_backlog, color: colors.kafka },
                  { key: 'r', label: 'Ready', value: q.ready, color: colors.ready },
                  { key: 'x', label: 'Running', value: q.running, color: colors.running },
                  { key: 's', label: 'Scheduled', value: q.scheduled, color: colors.scheduled },
                  { key: 't', label: 'Retrying', value: q.retries, color: colors.retries },
                ]}
              />
              <Stack direction="row" spacing={4} sx={{ flexWrap: 'wrap', mt: 3 }} useFlexGap>
                <Box>
                  <Typography variant="caption" color="text.secondary">
                    Processed (15m)
                  </Typography>
                  <Typography variant="h6">{fmtNum(q.perf.executed)}</Typography>
                </Box>
                <Box>
                  <Typography variant="caption" color="text.secondary">
                    Avg time
                  </Typography>
                  <Typography variant="h6">{fmtDuration(q.perf.avg_ms)}</Typography>
                </Box>
                <Box>
                  <Typography variant="caption" color="text.secondary">
                    Error rate
                  </Typography>
                  <Typography variant="h6" color={q.perf.error_rate > 0.05 ? 'error' : undefined}>
                    {q.perf.executed ? fmtPct(q.perf.error_rate) : '—'}
                  </Typography>
                </Box>
                <Box sx={{ flex: 1, minWidth: 200 }}>
                  <Typography variant="caption" color="text.secondary">
                    Trend
                  </Typography>
                  <MiniSpark data={q.perf.spark} width={260} />
                </Box>
              </Stack>
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, lg: 4 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="Configuration" slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0 }}>
              <KV
                items={[
                  ['Kafka topic', <span key="t" style={{ fontFamily: 'Roboto Mono, monospace' }}>{q.topic.topic || '—'}</span>],
                  ['Partitions', q.topic.partitions ?? '—'],
                  ['Replication', q.topic.replication_factor ?? '—'],
                  ['Retention', fmtRetention(q.topic.retention_ms)],
                  ['Ready window', q.config.window_max != null ? String(q.config.window_max) : q.default_window ? `${fmtNum(q.default_window)} (control default${q.kind === 'fair' ? ', per tenant' : ''})` : 'control default'],
                  ['Max attempts', String(q.config.max_attempts ?? 'handler default')],
                  ['Timeout', q.config.timeout_ms ? fmtDuration(Number(q.config.timeout_ms)) : 'handler default'],
                  ...(q.kind === 'plain'
                    ? q.lists.map((l): [string, string] => [`Priority ${l.priority} (${l.runtime})`, `${fmtNum(l.ready)} ready`])
                    : []),
                ]}
              />
              {(q.topic.warnings || []).map((w) => (
                <Chip key={w} size="small" color="warning" variant="outlined" label={w} sx={{ mt: 1.5, height: 'auto', '& .MuiChip-label': { whiteSpace: 'normal', py: 0.5 } }} />
              ))}
            </CardContent>
          </Card>
        </Grid>
      </Grid>

      <Card variant="outlined">
        <Stack direction="row" sx={{ alignItems: 'center', px: 2, borderBottom: 1, borderColor: 'divider' }}>
          <Tabs value={tab} onChange={(_, v) => setTab(v)} sx={{ flex: 1 }}>
            <Tab label={`Waiting (${fmtNum(q.jobs_total)})`} />
            <Tab label={`Running (${fmtNum(q.running)})`} />
          </Tabs>
          {tab === 0 && tenants.length ? (
            <TextField select label="Tenant" value={tenant} onChange={(e) => { setTenant(e.target.value); setPage(0) }} sx={{ minWidth: 180 }}>
              <MenuItem value="">All tenants</MenuItem>
              {tenants.map((t) => (
                <MenuItem key={t} value={t}>
                  {t}
                </MenuItem>
              ))}
            </TextField>
          ) : null}
        </Stack>
        {tab === 0 ? (
          <>
            <TableContainer>
              <Table size="small">
                <TableHead>
                  <TableRow>
                    <TableCell padding="checkbox" />
                    <TableCell>#</TableCell>
                    <TableCell>Job ID</TableCell>
                    <TableCell>Type</TableCell>
                    <TableCell>Arguments</TableCell>
                    <TableCell>Tenant</TableCell>
                    <TableCell>Batch</TableCell>
                    <TableCell align="right">Attempt</TableCell>
                    <TableCell>Enqueued</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {q.jobs.length === 0 ? (
                    <TableRow>
                      <TableCell colSpan={9}>
                        <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                          No jobs waiting in Redis.{q.kafka_backlog ? ` ${fmtNum(q.kafka_backlog)} more are queued in Kafka and are pulled in as the window frees up.` : ''}
                        </Typography>
                      </TableCell>
                    </TableRow>
                  ) : null}
                  {q.jobs.map((j, i) => (
                    <JobRow key={`${j.id}-${i}`} job={j} index={page * rows + i} />
                  ))}
                </TableBody>
              </Table>
            </TableContainer>
            <TablePagination
              component="div"
              count={q.jobs_total}
              page={page}
              rowsPerPage={rows}
              rowsPerPageOptions={[25, 50, 100]}
              onPageChange={(_, p) => setPage(p)}
              onRowsPerPageChange={(e) => {
                setRows(parseInt(e.target.value, 10))
                setPage(0)
              }}
            />
          </>
        ) : (
          <TableContainer>
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>Job ID</TableCell>
                  <TableCell>Type</TableCell>
                  <TableCell>Worker</TableCell>
                  <TableCell>Tenant</TableCell>
                  <TableCell align="right">Attempt</TableCell>
                  <TableCell align="right">Running for</TableCell>
                </TableRow>
              </TableHead>
              <TableBody>
                {q.running_jobs.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={6}>
                      <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                        Nothing running in this queue right now.
                      </Typography>
                    </TableCell>
                  </TableRow>
                ) : null}
                {q.running_jobs.map((j) => (
                  <TableRow key={j.id} hover>
                    <TableCell>
                      <CopyId value={j.id} display={truncate(j.id, 28)} />
                    </TableCell>
                    <TableCell sx={monoSx}>{j.type || '—'}</TableCell>
                    <TableCell sx={{ ...monoSx, color: 'text.secondary' }}>{truncate(j.wid || '—', 36)}</TableCell>
                    <TableCell>
                      <TenantChip tenantId={j.tnt} />
                    </TableCell>
                    <TableCell align="right">
                      {j.att}/{j.max_att}
                    </TableCell>
                    <TableCell align="right">{fmtDuration(j.running_ms)}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </TableContainer>
        )}
      </Card>
    </>
  )
}
