import { useState } from 'react'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import Checkbox from '@mui/material/Checkbox'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import MenuItem from '@mui/material/MenuItem'
import Stack from '@mui/material/Stack'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TablePagination from '@mui/material/TablePagination'
import TableRow from '@mui/material/TableRow'
import TextField from '@mui/material/TextField'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import ScheduleOutlinedIcon from '@mui/icons-material/ScheduleOutlined'
import ReplayOutlinedIcon from '@mui/icons-material/ReplayOutlined'
import AlarmOnOutlinedIcon from '@mui/icons-material/AlarmOnOutlined'
import WarningAmberRoundedIcon from '@mui/icons-material/WarningAmberRounded'
import BoltRoundedIcon from '@mui/icons-material/BoltRounded'
import { apiPost, waitForOp, type OpsAck, type Scheduled } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtIn, fmtNum, fmtTime, truncate } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { CopyId, ErrorBanner, RuntimeChip } from '../components/Common'
import { useFeedback } from '../components/Feedback'
import { LoadingBlock } from '../components/LoadingBlock'
import { MonoLink, monoSx } from '../components/MonoLink'
import { TenantChip } from '../components/TenantChip'

export function ScheduledPage({ kind }: { kind: 'scheduled' | 'retries' }) {
  const [page, setPage] = useState(0)
  const [rows, setRows] = useState(50)
  const [queue, setQueue] = useState('')
  const [selected, setSelected] = useState<Set<string>>(new Set())
  const { notify, confirm } = useFeedback()
  const path = `/api/scheduled?kind=${kind}&offset=${page * rows}&limit=${rows}${queue ? `&queue=${encodeURIComponent(queue)}` : ''}`
  const { data, error, loading, refresh } = usePoll<Scheduled>(path)
  const retries = kind === 'retries'

  const runNow = async (members: string[]) => {
    const ok = await confirm({
      title: `Run ${members.length} job${members.length === 1 ? '' : 's'} now?`,
      body: retries ? 'Selected retries skip the rest of their backoff and are dispatched immediately.' : 'Selected jobs are dispatched immediately instead of at their scheduled time.',
      confirmLabel: 'Run now',
    })
    if (!ok) return
    try {
      const ack = await apiPost<OpsAck>('/api/scheduled/run_now', { members })
      const res = await waitForOp(ack.command_id)
      notify(res ? `${fmtNum(Number(res.moved || 0))} jobs moved to run now` : 'Request queued')
      setSelected(new Set())
      void refresh()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }

  const s = data?.summary || {}
  const queues = Object.keys(s.by_queue || {})
  const items = data?.items || []
  const allSelected = items.length > 0 && items.every((i) => selected.has(i.member))

  return (
    <>
      <PageHeader
        title={retries ? 'Retries' : 'Scheduled'}
        subtitle={
          retries
            ? 'Failed attempts waiting out their exponential backoff. Each still has attempts left; exhausted jobs go to the dead letter queue.'
            : 'Jobs enqueued to run in the future. Only a pointer lives in Redis; the payload stays durable in the kbatch.delayed Kafka topic.'
        }
        actions={
          selected.size ? (
            <Button variant="contained" startIcon={<BoltRoundedIcon />} onClick={() => void runNow(Array.from(selected))}>
              Run {selected.size} now
            </Button>
          ) : undefined
        }
      />
      <ErrorBanner error={error} />
      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Scheduled" value={fmtNum(Math.max(0, Number(s.total || 0) - Number(s.retries || 0)))} icon={<ScheduleOutlinedIcon />} tone="info" to="/scheduled" />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Retries" value={fmtNum(s.retries)} icon={<ReplayOutlinedIcon />} tone="warning" to="/retries" />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Next due" value={s.next_due_ms ? fmtIn(s.next_due_ms) : '—'} caption={s.next_due_ms ? fmtTime(s.next_due_ms) : 'Nothing scheduled'} icon={<AlarmOnOutlinedIcon />} />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile
            label="Overdue (>60s)"
            value={fmtNum(s.overdue)}
            caption={s.overdue ? 'Dispatcher is behind — check the control plane' : `${fmtNum(s.dispatching)} dispatching now`}
            icon={<WarningAmberRoundedIcon />}
            tone={s.overdue ? 'error' : 'success'}
          />
        </Grid>
      </Grid>
      <Card variant="outlined">
        <Stack direction="row" spacing={2} sx={{ alignItems: 'center', p: 2 }}>
          <Typography variant="h6" sx={{ flex: 1 }}>
            {fmtNum(data?.total)} {retries ? 'retries' : 'scheduled jobs'}
            {s.truncated && queue ? <Typography component="span" variant="caption" color="text.secondary"> (filter scans the first 50,000)</Typography> : null}
          </Typography>
          <TextField select label="Queue" value={queue} onChange={(e) => { setQueue(e.target.value); setPage(0) }} sx={{ minWidth: 200 }}>
            <MenuItem value="">All queues</MenuItem>
            {queues.map((q) => (
              <MenuItem key={q} value={q}>
                {q}
              </MenuItem>
            ))}
          </TextField>
        </Stack>
        {loading ? (
          <LoadingBlock />
        ) : (
          <>
            <TableContainer>
              <Table size="small">
                <TableHead>
                  <TableRow>
                    <TableCell padding="checkbox">
                      <Checkbox
                        size="small"
                        checked={allSelected}
                        indeterminate={!allSelected && items.some((i) => selected.has(i.member))}
                        onChange={(_, on) => setSelected(on ? new Set(items.map((i) => i.member)) : new Set())}
                      />
                    </TableCell>
                    <TableCell>Runs</TableCell>
                    <TableCell>Job ID</TableCell>
                    <TableCell>Type</TableCell>
                    <TableCell>Queue</TableCell>
                    <TableCell>Tenant</TableCell>
                    <TableCell align="right">Attempt</TableCell>
                    <TableCell>Kafka pointer</TableCell>
                    <TableCell />
                  </TableRow>
                </TableHead>
                <TableBody>
                  {items.length === 0 ? (
                    <TableRow>
                      <TableCell colSpan={9}>
                        <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                          {retries ? 'No jobs waiting to retry.' : 'No jobs scheduled for the future.'}
                        </Typography>
                      </TableCell>
                    </TableRow>
                  ) : null}
                  {items.map((it) => (
                    <TableRow key={it.member} hover selected={selected.has(it.member)}>
                      <TableCell padding="checkbox">
                        <Checkbox
                          size="small"
                          checked={selected.has(it.member)}
                          onChange={(_, on) =>
                            setSelected((prev) => {
                              const n = new Set(prev)
                              if (on) n.add(it.member)
                              else n.delete(it.member)
                              return n
                            })
                          }
                        />
                      </TableCell>
                      <TableCell>
                        <Tooltip title={fmtTime(it.run_at_ms)}>
                          <span>{it.overdue ? <Chip size="small" color="error" label={fmtIn(it.run_at_ms)} /> : fmtIn(it.run_at_ms)}</span>
                        </Tooltip>
                      </TableCell>
                      <TableCell>
                        <CopyId value={it.id} display={truncate(it.id, 24)} />
                      </TableCell>
                      <TableCell sx={monoSx}>{it.type || '—'}</TableCell>
                      <TableCell>
                        <Stack direction="row" spacing={0.75} sx={{ alignItems: 'center' }}>
                          <MonoLink to={`/queues/${encodeURIComponent(it.queue)}`}>{it.queue}</MonoLink>
                          <RuntimeChip runtime={it.runtime} />
                        </Stack>
                      </TableCell>
                      <TableCell>
                        <TenantChip tenantId={it.tenant} />
                      </TableCell>
                      <TableCell align="right">{it.attempt}</TableCell>
                      <TableCell sx={{ ...monoSx, color: 'text.secondary' }}>
                        p{it.partition}@{it.offset}
                      </TableCell>
                      <TableCell align="right">
                        <Button size="small" onClick={() => void runNow([it.member])}>
                          Run now
                        </Button>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </TableContainer>
            <TablePagination
              component="div"
              count={data?.total || 0}
              page={page}
              rowsPerPage={rows}
              rowsPerPageOptions={[25, 50, 100, 250]}
              onPageChange={(_, p) => setPage(p)}
              onRowsPerPageChange={(e) => {
                setRows(parseInt(e.target.value, 10))
                setPage(0)
              }}
            />
          </>
        )}
      </Card>
    </>
  )
}
