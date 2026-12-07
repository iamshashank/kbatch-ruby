import Breadcrumbs from '@mui/material/Breadcrumbs'
import Button from '@mui/material/Button'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Grid from '@mui/material/Grid'
import Link from '@mui/material/Link'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'
import { PieChart } from '@mui/x-charts/PieChart'
import CancelOutlinedIcon from '@mui/icons-material/CancelOutlined'
import { Link as RouterLink, useParams } from 'react-router-dom'
import { apiPost, type Batch } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtDuration, fmtExact, fmtTime } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { CopyId, ErrorBanner, JsonView, KV } from '../components/Common'
import { useFeedback } from '../components/Feedback'
import { LoadingBlock } from '../components/LoadingBlock'
import { StatusChip } from '../components/StatusChip'
import { BatchProgress } from './BatchProgress'

const KNOWN = new Set(['id', 'description', 'status', 'total_jobs', 'touched_count', 'completed_count', 'failed_count', 'created_at_ms', 'finished_at_ms'])

export function BatchDetailPage() {
  const { id = '' } = useParams()
  const { data: b, error, loading, refresh } = usePoll<Batch>(`/api/batches/${encodeURIComponent(id)}`)
  const { notify, confirm } = useFeedback()
  const theme = useTheme()

  if (loading) return <LoadingBlock />
  if (!b) return <ErrorBanner error={error || 'Batch not found'} />

  const pending = Math.max(0, b.total_jobs - b.completed_count - b.failed_count)
  const extra = Object.fromEntries(Object.entries(b).filter(([k]) => !KNOWN.has(k)))

  const cancel = async () => {
    const ok = await confirm({
      title: 'Cancel batch?',
      danger: true,
      confirmLabel: 'Cancel batch',
      body: `${fmtExact(pending)} pending jobs will be skipped when they are picked up (they are acknowledged, not executed). Jobs already running finish normally.`,
    })
    if (!ok) return
    try {
      await apiPost('/api/batches/cancel', { batch_id: b.id })
      notify('Batch cancelled', 'warning')
      void refresh()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }

  return (
    <>
      <Breadcrumbs sx={{ mb: 1 }}>
        <Link component={RouterLink} to="/batches" underline="hover" color="inherit">
          Batches
        </Link>
        <Typography color="text.primary">{b.id}</Typography>
      </Breadcrumbs>
      <PageHeader
        title={b.description || b.id}
        subtitle={`Created ${fmtTime(b.created_at_ms)}`}
        actions={
          b.status === 'running' ? (
            <Button variant="outlined" color="error" startIcon={<CancelOutlinedIcon />} onClick={() => void cancel()}>
              Cancel batch
            </Button>
          ) : undefined
        }
      />
      <Grid container spacing={2}>
        <Grid size={{ xs: 12, md: 7 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="Progress" action={<StatusChip status={b.status} />} slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0 }}>
              <BatchProgress b={b} height={12} />
              <KV
                items={[
                  ['Batch ID', <CopyId key="id" value={b.id} />],
                  ['Total jobs', fmtExact(b.total_jobs)],
                  ['Started (touched)', fmtExact(b.touched_count)],
                  ['Succeeded', fmtExact(b.completed_count)],
                  ['Failed', fmtExact(b.failed_count)],
                  ['Pending', fmtExact(pending)],
                  ['Finished', b.finished_at_ms ? fmtTime(b.finished_at_ms) : '—'],
                  ['Duration', fmtDuration((b.finished_at_ms || Date.now()) - b.created_at_ms)],
                ]}
              />
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, md: 5 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader title="Outcome" slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0 }}>
              <PieChart
                height={220}
                series={[
                  {
                    innerRadius: 60,
                    paddingAngle: 2,
                    cornerRadius: 4,
                    data: [
                      { id: 0, value: b.completed_count, label: 'Succeeded', color: theme.palette.success.main },
                      { id: 1, value: b.failed_count, label: 'Failed', color: theme.palette.error.main },
                      { id: 2, value: pending, label: 'Pending', color: theme.palette.action.disabled },
                    ],
                  },
                ]}
              />
            </CardContent>
          </Card>
        </Grid>
        {Object.keys(extra).length ? (
          <Grid size={12}>
            <Card variant="outlined">
              <CardHeader title="Metadata & callbacks" slotProps={{ title: { variant: 'h6' } }} />
              <CardContent sx={{ pt: 0 }}>
                <JsonView value={extra} />
              </CardContent>
            </Card>
          </Grid>
        ) : null}
      </Grid>
    </>
  )
}
