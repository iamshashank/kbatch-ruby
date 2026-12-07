import Card from '@mui/material/Card'
import Chip from '@mui/material/Chip'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import type { AuditEntry } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtTime } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { ErrorBanner } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'
import { monoSx } from '../components/MonoLink'

const DESTRUCTIVE = new Set(['purge_queue', 'delete_dlt', 'cancel_batch', 'cron_delete', 'pause_queue', 'pause_tenant'])

export function AuditPage() {
  const { data, error, loading } = usePoll<{ items: AuditEntry[] }>('/api/audit?limit=500')
  return (
    <>
      <PageHeader title="Audit log" subtitle="The last 1,000 operator actions: queue pauses, purges, replays, deletions, config changes. Identity comes from KBatch.config.web_actor." />
      <ErrorBanner error={error} />
      <Card variant="outlined">
        {loading ? (
          <LoadingBlock />
        ) : (
          <TableContainer>
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>When</TableCell>
                  <TableCell>Action</TableCell>
                  <TableCell>By</TableCell>
                  <TableCell>Parameters</TableCell>
                  <TableCell>Result</TableCell>
                </TableRow>
              </TableHead>
              <TableBody>
                {(data?.items || []).length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={5}>
                      <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                        No actions recorded yet.
                      </Typography>
                    </TableCell>
                  </TableRow>
                ) : null}
                {(data?.items || []).map((a, i) => {
                  const params = { ...(a.params || {}), ...(a.ids ? { ids: a.ids } : {}) }
                  const res = a.result || {}
                  return (
                    <TableRow key={`${a.id || ''}-${i}`} hover>
                      <TableCell>
                        <Tooltip title={fmtTime(a.requested_ms)}>
                          <span>{fmtAgo(a.requested_ms)}</span>
                        </Tooltip>
                      </TableCell>
                      <TableCell>
                        <Chip size="small" label={a.op.replace(/_/g, ' ')} color={DESTRUCTIVE.has(a.op) ? 'warning' : 'default'} variant="outlined" />
                      </TableCell>
                      <TableCell>{a.by || 'web'}</TableCell>
                      <TableCell sx={{ ...monoSx, maxWidth: 420, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                        {Object.entries(params).map(([k, v]) => `${k}=${v}`).join('  ') || '—'}
                      </TableCell>
                      <TableCell sx={{ ...monoSx, color: res.ok === false ? 'error.main' : 'text.secondary' }}>
                        {Object.entries(res).map(([k, v]) => `${k}=${typeof v === 'object' ? JSON.stringify(v) : String(v)}`).join('  ')}
                      </TableCell>
                    </TableRow>
                  )
                })}
              </TableBody>
            </Table>
          </TableContainer>
        )}
      </Card>
    </>
  )
}
