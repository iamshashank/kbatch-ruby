import Box from '@mui/material/Box'
import Stack from '@mui/material/Stack'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'
import { fmtExact, fmtNum } from '../lib/format'

export type Segment = { key: string; label: string; value: number; color: string }

export function useStageColors() {
  const t = useTheme()
  return {
    kafka: t.palette.secondary.main,
    ready: t.palette.primary.main,
    running: t.palette.success.main,
    scheduled: t.palette.info.light,
    retries: t.palette.warning.main,
    outbox: '#a142f4',
    dead: t.palette.error.main,
  }
}

/** Segmented bar showing where a queue's remaining jobs currently are. */
export function JobsLeftBar({ segments, showLegend = false, height = 8 }: { segments: Segment[]; showLegend?: boolean; height?: number }) {
  const total = segments.reduce((a, s) => a + s.value, 0)
  return (
    <Box>
      <Tooltip
        title={
          <Stack spacing={0.25}>
            {segments.map((s) => (
              <Stack key={s.key} direction="row" spacing={1} sx={{ justifyContent: 'space-between' }}>
                <span>{s.label}</span>
                <b>{fmtExact(s.value)}</b>
              </Stack>
            ))}
          </Stack>
        }
      >
        <Box sx={{ display: 'flex', height, borderRadius: height, overflow: 'hidden', bgcolor: 'action.hover', minWidth: 120 }}>
          {total > 0
            ? segments.map((s) =>
                s.value > 0 ? (
                  <Box key={s.key} sx={{ width: `${Math.max((s.value / total) * 100, 1.5)}%`, bgcolor: s.color, transition: 'width .4s ease' }} />
                ) : null,
              )
            : null}
        </Box>
      </Tooltip>
      {showLegend ? (
        <Stack direction="row" spacing={2} useFlexGap sx={{ flexWrap: 'wrap', mt: 1 }}>
          {segments.map((s) => (
            <Stack key={s.key} direction="row" spacing={0.75} sx={{ alignItems: 'center' }}>
              <Box sx={{ width: 8, height: 8, borderRadius: '50%', bgcolor: s.color }} />
              <Typography variant="caption" color="text.secondary">
                {s.label} <b>{fmtNum(s.value)}</b>
              </Typography>
            </Stack>
          ))}
        </Stack>
      ) : null}
    </Box>
  )
}
