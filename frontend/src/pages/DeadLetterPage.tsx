import { Fragment, useMemo, useState } from 'react'
import Alert from '@mui/material/Alert'
import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import Checkbox from '@mui/material/Checkbox'
import Chip from '@mui/material/Chip'
import Collapse from '@mui/material/Collapse'
import Grid from '@mui/material/Grid'
import IconButton from '@mui/material/IconButton'
import InputAdornment from '@mui/material/InputAdornment'
import Stack from '@mui/material/Stack'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TablePagination from '@mui/material/TablePagination'
import TableRow from '@mui/material/TableRow'
import TextField from '@mui/material/TextField'
import Typography from '@mui/material/Typography'
import KeyboardArrowDownIcon from '@mui/icons-material/KeyboardArrowDown'
import KeyboardArrowRightIcon from '@mui/icons-material/KeyboardArrowRight'
import ReplayRoundedIcon from '@mui/icons-material/ReplayRounded'
import DeleteOutlineRoundedIcon from '@mui/icons-material/DeleteOutlineRounded'
import SearchRoundedIcon from '@mui/icons-material/SearchRounded'
import { apiPost, waitForOp, type DLTItem, type OpsAck } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtNum, fmtTime, truncate } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { CopyId, ErrorBanner, JsonView, KV, RuntimeChip } from '../components/Common'
import { useFeedback } from '../components/Feedback'
import { LoadingBlock } from '../components/LoadingBlock'
import { MonoLink, monoSx } from '../components/MonoLink'
import { TenantChip } from '../components/TenantChip'

const REASON_COLOR: Record<string, 'error' | 'warning' | 'default' | 'info' | 'secondary'> = {
  retries_exhausted: 'error',
  permanent_error: 'error',
  orphaned_exhausted: 'warning',
  expired: 'default',
  purged: 'info',
  corrupt_record: 'secondary',
  orphaned_corrupt: 'secondary',
}

function DLTRow({ item, selected, onSelect }: { item: DLTItem; selected: boolean; onSelect: (on: boolean) => void }) {
  const [open, setOpen] = useState(false)
  const env = item.envelope
  return (
    <Fragment>
      <TableRow hover selected={selected} sx={{ '& > td': { borderBottom: open ? 'none' : undefined } }}>
        <TableCell padding="checkbox">
          <Checkbox size="small" checked={selected} onChange={(_, on) => onSelect(on)} />
        </TableCell>
        <TableCell padding="checkbox">
          <IconButton size="small" onClick={() => setOpen((o) => !o)}>
            {open ? <KeyboardArrowDownIcon fontSize="small" /> : <KeyboardArrowRightIcon fontSize="small" />}
          </IconButton>
        </TableCell>
        <TableCell>{fmtAgo(item.failed_at_ms)}</TableCell>
        <TableCell>
          <CopyId value={item.id} display={truncate(item.id, 22)} />
        </TableCell>
        <TableCell sx={monoSx}>{env?.type || '—'}</TableCell>
        <TableCell>{env?.q ? <MonoLink to={`/queues/${encodeURIComponent(env.q)}`}>{env.q}</MonoLink> : '—'}</TableCell>
        <TableCell>
          <Chip size="small" label={item.reason.replace(/_/g, ' ')} color={REASON_COLOR[item.reason] || 'default'} variant="outlined" />
        </TableCell>
        <TableCell sx={{ maxWidth: 380 }}>
          <Typography variant="body2" noWrap title={item.error_message}>
            {item.error_class ? <b>{item.error_class}: </b> : null}
            {item.error_message || '—'}
          </Typography>
        </TableCell>
        <TableCell align="right">{env ? `${env.att}/${env.max_att}` : '—'}</TableCell>
      </TableRow>
      <TableRow>
        <TableCell colSpan={9} sx={{ py: 0 }}>
          <Collapse in={open} unmountOnExit>
            <Grid container spacing={2} sx={{ py: 2 }}>
              <Grid size={{ xs: 12, md: 5 }}>
                <KV
                  items={[
                    ['Failed at', fmtTime(item.failed_at_ms)],
                    ['Runtime', <RuntimeChip key="rt" runtime={env?.rt} />],
                    ['Tenant', <TenantChip key="t" tenantId={env?.tnt} />],
                    ['Batch', env?.bid ? <MonoLink key="b" to={`/batches/${env.bid}`}>{env.bid}</MonoLink> : '—'],
                    ['Kafka record', item.source || `kbatch.dead_letter p${item.kafka_partition}@${item.kafka_offset}`],
                    ['Enqueued', fmtTime(env?.enq_at)],
                  ]}
                />
              </Grid>
              <Grid size={{ xs: 12, md: 7 }}>
                <Stack spacing={1.5}>
                  {item.backtrace ? (
                    <Box>
                      <Typography variant="caption" color="text.secondary">
                        Backtrace
                      </Typography>
                      <JsonView value={item.backtrace} maxHeight={200} />
                    </Box>
                  ) : null}
                  <Box>
                    <Typography variant="caption" color="text.secondary">
                      {env ? 'Arguments' : 'Raw payload (could not be decoded)'}
                    </Typography>
                    <JsonView value={env ? env.args ?? {} : item.raw || ''} maxHeight={220} />
                  </Box>
                </Stack>
              </Grid>
            </Grid>
          </Collapse>
        </TableCell>
      </TableRow>
    </Fragment>
  )
}

export function DeadLetterPage() {
  const [page, setPage] = useState(0)
  const [rows, setRows] = useState(50)
  const [q, setQ] = useState('')
  const [selected, setSelected] = useState<Set<string>>(new Set())
  const { notify, confirm } = useFeedback()
  const { data, error, loading, refresh } = usePoll<{ items: DLTItem[]; total: number }>(`/api/dlt?offset=${page * rows}&limit=${rows}`)

  const items = useMemo(() => {
    const needle = q.toLowerCase()
    return (data?.items || []).filter(
      (i) => !needle || [i.id, i.reason, i.error_class, i.error_message, i.envelope?.type, i.envelope?.q, i.envelope?.tnt].some((v) => v?.toLowerCase().includes(needle)),
    )
  }, [data, q])

  const act = async (kind: 'replay' | 'delete', ids: string[]) => {
    const ok = await confirm(
      kind === 'replay'
        ? { title: `Replay ${ids.length} job${ids.length === 1 ? '' : 's'}?`, body: 'Each job is re-enqueued with a fresh attempt budget from the original Kafka record. Batches are updated when the replayed job finishes.', confirmLabel: 'Replay' }
        : {
            title: `Permanently delete ${ids.length} job${ids.length === 1 ? '' : 's'}?`,
            body: 'This removes the jobs from the dead letter view. They will not run again and cannot be replayed from the console. The original Kafka record remains until topic retention removes it. This action is recorded in the audit log.',
            confirmLabel: 'Delete permanently',
            danger: true,
            typeToConfirm: 'DELETE',
          },
    )
    if (!ok) return
    try {
      const ack = await apiPost<OpsAck>(`/api/dlt/${kind}`, { ids })
      const res = await waitForOp(ack.command_id, 30000)
      if (kind === 'replay') notify(res ? `${fmtNum(Number(res.replayed || 0))} of ${ids.length} jobs replayed` : 'Replay requested')
      else notify(`${ids.length} jobs deleted from the dead letter queue`, 'warning')
      setSelected(new Set())
      void refresh()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }

  const allSelected = items.length > 0 && items.every((i) => selected.has(i.id))

  return (
    <>
      <PageHeader
        title="Dead letter"
        subtitle="Jobs that exhausted retries, failed permanently, expired, or were purged. Every record is also kept in the kbatch.dead_letter Kafka topic."
        actions={
          <Stack direction="row" spacing={1}>
            <Button variant="contained" startIcon={<ReplayRoundedIcon />} disabled={!selected.size} onClick={() => void act('replay', Array.from(selected))}>
              Replay{selected.size ? ` ${selected.size}` : ''}
            </Button>
            <Button variant="outlined" color="error" startIcon={<DeleteOutlineRoundedIcon />} disabled={!selected.size} onClick={() => void act('delete', Array.from(selected))}>
              Delete
            </Button>
          </Stack>
        }
      />
      <ErrorBanner error={error} />
      {data && data.total >= 10000 ? (
        <Alert severity="warning" variant="outlined" sx={{ mb: 2 }}>
          The console keeps the newest 10,000 dead letters. Older records are still in the kbatch.dead_letter Kafka topic and can be re-published from there.
        </Alert>
      ) : null}
      <Card variant="outlined">
        <Stack direction="row" spacing={2} sx={{ alignItems: 'center', p: 2 }}>
          <Typography variant="h6" sx={{ flex: 1 }}>
            {fmtNum(data?.total)} dead jobs
          </Typography>
          <TextField
            placeholder="Search this page"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            sx={{ width: 300 }}
            slotProps={{ input: { startAdornment: <InputAdornment position="start"><SearchRoundedIcon fontSize="small" /></InputAdornment> } }}
          />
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
                      <Checkbox size="small" checked={allSelected} indeterminate={!allSelected && items.some((i) => selected.has(i.id))} onChange={(_, on) => setSelected(on ? new Set(items.map((i) => i.id)) : new Set())} />
                    </TableCell>
                    <TableCell padding="checkbox" />
                    <TableCell>Failed</TableCell>
                    <TableCell>Job ID</TableCell>
                    <TableCell>Type</TableCell>
                    <TableCell>Queue</TableCell>
                    <TableCell>Reason</TableCell>
                    <TableCell>Error</TableCell>
                    <TableCell align="right">Attempts</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {items.length === 0 ? (
                    <TableRow>
                      <TableCell colSpan={9}>
                        <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                          {data?.total ? 'No dead jobs match the search on this page.' : 'The dead letter queue is empty.'}
                        </Typography>
                      </TableCell>
                    </TableRow>
                  ) : null}
                  {items.map((it) => (
                    <DLTRow
                      key={it.id}
                      item={it}
                      selected={selected.has(it.id)}
                      onSelect={(on) =>
                        setSelected((prev) => {
                          const n = new Set(prev)
                          if (on) n.add(it.id)
                          else n.delete(it.id)
                          return n
                        })
                      }
                    />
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
              onPageChange={(_, p) => {
                setPage(p)
                setSelected(new Set())
              }}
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
