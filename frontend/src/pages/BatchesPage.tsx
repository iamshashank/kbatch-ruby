import { useState } from 'react'
import Card from '@mui/material/Card'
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
import Typography from '@mui/material/Typography'
import InventoryRoundedIcon from '@mui/icons-material/InventoryRounded'
import TaskAltRoundedIcon from '@mui/icons-material/TaskAltRounded'
import ErrorOutlineRoundedIcon from '@mui/icons-material/ErrorOutlineRounded'
import CancelOutlinedIcon from '@mui/icons-material/CancelOutlined'
import { useNavigate } from 'react-router-dom'
import type { Batch, Overview } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtDuration, fmtNum } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { ErrorBanner } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'
import { MonoLink } from '../components/MonoLink'
import { StatusChip } from '../components/StatusChip'
import { BatchProgress } from './BatchProgress'

const FILTERS = ['all', 'running', 'done', 'cancelled']

export function BatchesPage() {
  const [filter, setFilter] = useState('all')
  const { data, error, loading } = usePoll<{ batches: Batch[] }>(`/api/batches?filter=${filter}&limit=200`)
  const { data: ov } = usePoll<Overview>('/api/overview')
  const navigate = useNavigate()
  const c = ov?.batch_counts || {}

  return (
    <>
      <PageHeader title="Batches" subtitle="Groups of jobs tracked to completion with exactly-once success and failure bitmaps." />
      <ErrorBanner error={error} />
      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Running" value={fmtNum(Number(c.running || 0))} icon={<InventoryRoundedIcon />} />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Succeeded" value={fmtNum(Number(c.success || 0))} icon={<TaskAltRoundedIcon />} tone="success" />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Completed with failures" value={fmtNum(Number(c.complete || 0))} icon={<ErrorOutlineRoundedIcon />} tone="warning" />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Cancelled" value={fmtNum(Number(c.cancelled || 0))} icon={<CancelOutlinedIcon />} tone="secondary" />
        </Grid>
      </Grid>
      <Card variant="outlined">
        <Tabs value={filter} onChange={(_, v) => setFilter(v)} sx={{ px: 2, borderBottom: 1, borderColor: 'divider' }}>
          {FILTERS.map((f) => (
            <Tab key={f} value={f} label={f[0].toUpperCase() + f.slice(1)} />
          ))}
        </Tabs>
        {loading ? (
          <LoadingBlock />
        ) : (
          <TableContainer>
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>Batch</TableCell>
                  <TableCell>Description</TableCell>
                  <TableCell>Status</TableCell>
                  <TableCell sx={{ minWidth: 220 }}>Progress</TableCell>
                  <TableCell align="right">Jobs</TableCell>
                  <TableCell align="right">Failed</TableCell>
                  <TableCell>Created</TableCell>
                  <TableCell align="right">Duration</TableCell>
                </TableRow>
              </TableHead>
              <TableBody>
                {(data?.batches || []).length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={8}>
                      <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                        No batches.
                      </Typography>
                    </TableCell>
                  </TableRow>
                ) : null}
                {(data?.batches || []).map((b) => (
                  <TableRow key={b.id} hover sx={{ cursor: 'pointer' }} onClick={() => navigate(`/batches/${b.id}`)}>
                    <TableCell>
                      <MonoLink to={`/batches/${b.id}`}>{b.id}</MonoLink>
                    </TableCell>
                    <TableCell sx={{ maxWidth: 260 }}>
                      <Typography variant="body2" noWrap>
                        {b.description || '—'}
                      </Typography>
                    </TableCell>
                    <TableCell>
                      <StatusChip status={b.status} />
                    </TableCell>
                    <TableCell>
                      <BatchProgress b={b} />
                    </TableCell>
                    <TableCell align="right">{fmtNum(b.total_jobs)}</TableCell>
                    <TableCell align="right" sx={{ color: b.failed_count ? 'error.main' : undefined }}>
                      {fmtNum(b.failed_count)}
                    </TableCell>
                    <TableCell>{fmtAgo(b.created_at_ms)}</TableCell>
                    <TableCell align="right">
                      <Stack>{fmtDuration((b.finished_at_ms || Date.now()) - b.created_at_ms)}</Stack>
                    </TableCell>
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
