import { useState } from 'react'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import Dialog from '@mui/material/Dialog'
import DialogActions from '@mui/material/DialogActions'
import DialogContent from '@mui/material/DialogContent'
import DialogTitle from '@mui/material/DialogTitle'
import Grid from '@mui/material/Grid'
import IconButton from '@mui/material/IconButton'
import MenuItem from '@mui/material/MenuItem'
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
import AddRoundedIcon from '@mui/icons-material/AddRounded'
import BoltRoundedIcon from '@mui/icons-material/BoltRounded'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import DeleteOutlineRoundedIcon from '@mui/icons-material/DeleteOutlineRounded'
import { apiPost, type ConfigView, type CronSpec, type OpsAck } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtIn, fmtTime } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { ErrorBanner, RuntimeChip } from '../components/Common'
import { useFeedback } from '../components/Feedback'
import { LoadingBlock } from '../components/LoadingBlock'
import { monoSx } from '../components/MonoLink'

const EMPTY: CronSpec = { name: '', cron: '', tz: 'UTC', job_type: '', queue: '', runtime: '', tenant_id: '', args: {}, misfire_policy: 'fire_once', enabled: true }

function CronDialog({ initial, onClose, onSaved }: { initial: CronSpec | null; onClose: () => void; onSaved: () => void }) {
  const [spec, setSpec] = useState<CronSpec>(initial || EMPTY)
  const [args, setArgs] = useState(JSON.stringify(initial?.args || {}, null, 2))
  const [err, setErr] = useState<string | null>(null)
  const { notify } = useFeedback()
  const set = (k: keyof CronSpec) => (e: React.ChangeEvent<HTMLInputElement>) => setSpec((s) => ({ ...s, [k]: e.target.value }))

  const save = async () => {
    let parsed: Record<string, unknown>
    try {
      parsed = JSON.parse(args || '{}')
    } catch {
      setErr('Arguments must be a JSON object')
      return
    }
    try {
      await apiPost('/api/cron', { ...spec, args: parsed })
      notify(`Schedule ${spec.name} saved`)
      onSaved()
      onClose()
    } catch (e) {
      setErr((e as Error).message)
    }
  }

  return (
    <Dialog open onClose={onClose} maxWidth="sm" fullWidth>
      <DialogTitle>{initial ? `Edit ${initial.name}` : 'New recurring job'}</DialogTitle>
      <DialogContent>
        <Grid container spacing={2} sx={{ mt: 0.5 }}>
          <Grid size={6}>
            <TextField fullWidth label="Name" value={spec.name} onChange={set('name')} disabled={!!initial} required />
          </Grid>
          <Grid size={6}>
            <TextField fullWidth label="Job type" value={spec.job_type} onChange={set('job_type')} required />
          </Grid>
          <Grid size={6}>
            <TextField fullWidth label="Cron expression" placeholder="*/5 * * * *" value={spec.cron} onChange={set('cron')} required slotProps={{ htmlInput: { style: { fontFamily: 'Roboto Mono, monospace' } } }} />
          </Grid>
          <Grid size={6}>
            <TextField fullWidth label="Time zone" value={spec.tz} onChange={set('tz')} />
          </Grid>
          <Grid size={4}>
            <TextField fullWidth label="Queue" placeholder="handler default" value={spec.queue} onChange={set('queue')} />
          </Grid>
          <Grid size={4}>
            <TextField select fullWidth label="Runtime" value={spec.runtime || ''} onChange={set('runtime')}>
              <MenuItem value="">Handler default</MenuItem>
              <MenuItem value="go">Go</MenuItem>
              <MenuItem value="ruby">Ruby</MenuItem>
            </TextField>
          </Grid>
          <Grid size={4}>
            <TextField select fullWidth label="If a run is missed" value={spec.misfire_policy || 'fire_once'} onChange={set('misfire_policy')}>
              <MenuItem value="fire_once">Run once</MenuItem>
              <MenuItem value="skip">Skip</MenuItem>
              <MenuItem value="backfill">Backfill (max 100)</MenuItem>
            </TextField>
          </Grid>
          <Grid size={12}>
            <TextField fullWidth label="Tenant" value={spec.tenant_id} onChange={set('tenant_id')} />
          </Grid>
          <Grid size={12}>
            <TextField fullWidth multiline minRows={3} label="Arguments (JSON)" value={args} onChange={(e) => setArgs(e.target.value)} slotProps={{ htmlInput: { style: { fontFamily: 'Roboto Mono, monospace', fontSize: 13 } } }} />
          </Grid>
        </Grid>
        {err ? (
          <Typography color="error" variant="body2" sx={{ mt: 1.5 }}>
            {err}
          </Typography>
        ) : null}
      </DialogContent>
      <DialogActions sx={{ px: 3, pb: 2 }}>
        <Button onClick={onClose}>Cancel</Button>
        <Button variant="contained" onClick={() => void save()} disabled={!spec.name || !spec.cron || !spec.job_type}>
          Save
        </Button>
      </DialogActions>
    </Dialog>
  )
}

export function RecurringPage() {
  const { data, error, loading, refresh } = usePoll<ConfigView>('/api/config')
  const [editing, setEditing] = useState<CronSpec | null | 'new'>(null)
  const { notify, confirm } = useFeedback()
  const specs = Object.values(data?.cron_specs || {}).sort((a, b) => a.name.localeCompare(b.name))
  const states = data?.cron_states || {}

  const toggle = async (s: CronSpec, enabled: boolean) => {
    try {
      await apiPost('/api/cron', { ...s, enabled })
      notify(`${s.name} ${enabled ? 'enabled' : 'disabled'}`, enabled ? 'success' : 'warning')
      void refresh()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }
  const trigger = async (s: CronSpec) => {
    try {
      await apiPost<OpsAck>('/api/ops', { op: 'trigger_cron', params: { name: s.name } })
      notify(`${s.name} enqueued now`)
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }
  const remove = async (s: CronSpec) => {
    if (!(await confirm({ title: `Delete ${s.name}?`, body: 'The schedule stops firing. Jobs it already enqueued are not affected.', danger: true, confirmLabel: 'Delete' }))) return
    try {
      await apiPost('/api/cron/delete', { name: s.name })
      notify(`${s.name} deleted`, 'warning')
      void refresh()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }

  return (
    <>
      <PageHeader
        title="Recurring"
        subtitle="Cron schedules evaluated by the control plane. Each fire instant is de-duplicated in Redis, so multiple control pods never double-fire."
        actions={
          <Button variant="contained" startIcon={<AddRoundedIcon />} onClick={() => setEditing('new')}>
            New schedule
          </Button>
        }
      />
      <ErrorBanner error={error} />
      <Card variant="outlined">
        {loading ? (
          <LoadingBlock />
        ) : (
          <TableContainer>
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>Enabled</TableCell>
                  <TableCell>Name</TableCell>
                  <TableCell>Schedule</TableCell>
                  <TableCell>Job type</TableCell>
                  <TableCell>Queue</TableCell>
                  <TableCell>Next run</TableCell>
                  <TableCell>Last run</TableCell>
                  <TableCell />
                </TableRow>
              </TableHead>
              <TableBody>
                {specs.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={8}>
                      <Typography variant="body2" color="text.secondary" sx={{ py: 3, textAlign: 'center' }}>
                        No recurring jobs configured.
                      </Typography>
                    </TableCell>
                  </TableRow>
                ) : null}
                {specs.map((s) => {
                  const st = (states[s.name] || {}) as { next_run_ms?: number; last_fire_ms?: number; last_error?: string }
                  return (
                    <TableRow key={s.name} hover sx={{ opacity: s.enabled ? 1 : 0.6 }}>
                      <TableCell>
                        <Switch size="small" checked={s.enabled} onChange={(_, on) => void toggle(s, on)} />
                      </TableCell>
                      <TableCell sx={{ fontWeight: 500 }}>{s.name}</TableCell>
                      <TableCell>
                        <Typography sx={monoSx}>{s.cron}</Typography>
                        <Typography variant="caption" color="text.secondary">
                          {s.tz || 'UTC'} · {s.misfire_policy || 'fire_once'}
                        </Typography>
                      </TableCell>
                      <TableCell sx={monoSx}>{s.job_type}</TableCell>
                      <TableCell>
                        <Stack direction="row" spacing={0.75} sx={{ alignItems: 'center' }}>
                          <span>{s.queue || 'default'}</span>
                          <RuntimeChip runtime={s.runtime} />
                        </Stack>
                      </TableCell>
                      <TableCell>
                        <Tooltip title={fmtTime(st.next_run_ms)}>
                          <span>{s.enabled ? fmtIn(st.next_run_ms) : '—'}</span>
                        </Tooltip>
                      </TableCell>
                      <TableCell>
                        <Typography variant="body2">{fmtAgo(st.last_fire_ms)}</Typography>
                        {st.last_error ? (
                          <Typography variant="caption" color="error">
                            {st.last_error}
                          </Typography>
                        ) : null}
                      </TableCell>
                      <TableCell align="right" sx={{ whiteSpace: 'nowrap' }}>
                        <Tooltip title="Run now">
                          <IconButton size="small" onClick={() => void trigger(s)}>
                            <BoltRoundedIcon fontSize="small" />
                          </IconButton>
                        </Tooltip>
                        <Tooltip title="Edit">
                          <IconButton size="small" onClick={() => setEditing(s)}>
                            <EditOutlinedIcon fontSize="small" />
                          </IconButton>
                        </Tooltip>
                        <Tooltip title="Delete">
                          <IconButton size="small" onClick={() => void remove(s)}>
                            <DeleteOutlineRoundedIcon fontSize="small" />
                          </IconButton>
                        </Tooltip>
                      </TableCell>
                    </TableRow>
                  )
                })}
              </TableBody>
            </Table>
          </TableContainer>
        )}
      </Card>
      {editing ? <CronDialog initial={editing === 'new' ? null : editing} onClose={() => setEditing(null)} onSaved={() => void refresh()} /> : null}
    </>
  )
}
