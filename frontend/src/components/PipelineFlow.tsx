import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import CardActionArea from '@mui/material/CardActionArea'
import Stack from '@mui/material/Stack'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'
import ArrowForwardRoundedIcon from '@mui/icons-material/ArrowForwardRounded'
import { Link as RouterLink } from 'react-router-dom'
import type { Census } from '../api/client'
import { fmtNum } from '../lib/format'
import { useStageColors } from './JobsLeftBar'

type Stage = { key: keyof Census; label: string; hint: string; to?: string; color: string }

/**
 * Where every unfinished job is right now. Each stage is a durable store (Kafka log, Redis list,
 * lease, scheduled pointer, outbox), so the stages add up to the exact number of jobs left.
 */
export function PipelineFlow({ census }: { census: Census }) {
  const theme = useTheme()
  const c = useStageColors()
  const stages: Stage[] = [
    { key: 'kafka_backlog', label: 'In Kafka', hint: 'Enqueued and durable in Kafka, not yet pulled into a Redis ready window (backpressure or paused queue).', to: '/kafka', color: c.kafka },
    { key: 'ready', label: 'Ready', hint: 'In Redis ready windows, waiting for a free worker slot.', to: '/queues', color: c.ready },
    { key: 'running', label: 'Running', hint: 'Leased by a worker right now. A crashed worker’s leases are reclaimed and retried.', to: '/busy', color: c.running },
    { key: 'scheduled', label: 'Scheduled', hint: 'Future jobs (perform_in / perform_at), payload kept in kbatch.delayed.', to: '/scheduled', color: c.scheduled },
    { key: 'retries', label: 'Retrying', hint: 'Failed attempts waiting for their backoff to elapse.', to: '/retries', color: c.retries },
    { key: 'outbox', label: 'Outbox', hint: 'Retries, callbacks and dead letters waiting to be written back to Kafka.', color: c.outbox },
  ]
  return (
    <Box>
      <Stack direction={{ xs: 'column', lg: 'row' }} spacing={1} sx={{ alignItems: 'stretch' }}>
        {stages.map((s, i) => (
          <Stack key={s.key} direction="row" spacing={1} sx={{ alignItems: 'center', flex: 1, minWidth: 0 }}>
            <Tooltip title={s.hint}>
              <Card
                variant="outlined"
                sx={{
                  flex: 1,
                  minWidth: 0,
                  borderColor: alpha(s.color, 0.5),
                  background: `linear-gradient(180deg, ${alpha(s.color, theme.palette.mode === 'dark' ? 0.18 : 0.08)}, transparent)`,
                }}
              >
                <CardActionArea component={s.to ? RouterLink : 'div'} to={s.to} sx={{ px: 1.75, py: 1.5 }}>
                  <Stack direction="row" spacing={0.75} sx={{ alignItems: 'center' }}>
                    <Box sx={{ width: 8, height: 8, borderRadius: '50%', bgcolor: s.color }} />
                    <Typography variant="caption" color="text.secondary" noWrap>
                      {s.label}
                    </Typography>
                  </Stack>
                  <Typography variant="h5" sx={{ mt: 0.25, fontVariantNumeric: 'tabular-nums' }}>
                    {fmtNum(census[s.key])}
                  </Typography>
                </CardActionArea>
              </Card>
            </Tooltip>
            {i < stages.length - 1 ? (
              <ArrowForwardRoundedIcon sx={{ color: 'text.disabled', fontSize: 18, display: { xs: 'none', lg: 'block' } }} />
            ) : null}
          </Stack>
        ))}
      </Stack>
    </Box>
  )
}
