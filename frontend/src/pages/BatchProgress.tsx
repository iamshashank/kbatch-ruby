import Box from '@mui/material/Box'
import Stack from '@mui/material/Stack'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import type { Batch } from '../api/client'
import { fmtExact } from '../lib/format'

/** Material progress bar with succeeded (green) and failed (red) segments. */
export function BatchProgress({ b, height = 8, showLabel = true }: { b: Batch; height?: number; showLabel?: boolean }) {
  const total = Math.max(b.total_jobs, 1)
  const ok = (b.completed_count / total) * 100
  const fail = (b.failed_count / total) * 100
  const pct = ((b.completed_count + b.failed_count) / total) * 100
  return (
    <Tooltip title={`${fmtExact(b.completed_count)} succeeded · ${fmtExact(b.failed_count)} failed · ${fmtExact(Math.max(0, b.total_jobs - b.completed_count - b.failed_count))} pending`}>
      <Stack direction="row" spacing={1} sx={{ alignItems: 'center' }}>
        <Box sx={{ flex: 1, position: 'relative', height, borderRadius: height, bgcolor: 'action.hover', overflow: 'hidden', minWidth: 120 }}>
          <Box sx={{ position: 'absolute', inset: 0, width: `${ok}%`, bgcolor: 'success.main', transition: 'width .4s ease' }} />
          <Box sx={{ position: 'absolute', top: 0, bottom: 0, left: `${ok}%`, width: `${fail}%`, bgcolor: 'error.main', transition: 'all .4s ease' }} />
        </Box>
        {showLabel ? (
          <Typography variant="caption" color="text.secondary" sx={{ minWidth: 40, textAlign: 'right', fontVariantNumeric: 'tabular-nums' }}>
            {pct.toFixed(pct < 10 && pct > 0 ? 1 : 0)}%
          </Typography>
        ) : null}
      </Stack>
    </Tooltip>
  )
}
