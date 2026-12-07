import type { ReactNode } from 'react'
import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import CardActionArea from '@mui/material/CardActionArea'
import CardContent from '@mui/material/CardContent'
import Stack from '@mui/material/Stack'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'
import { SparkLineChart } from '@mui/x-charts/SparkLineChart'
import { Link as RouterLink } from 'react-router-dom'

export type Tone = 'primary' | 'success' | 'warning' | 'error' | 'info' | 'secondary'

export function StatTile({
  label,
  value,
  caption,
  icon,
  tone = 'primary',
  spark,
  to,
  hint,
}: {
  label: string
  value: ReactNode
  caption?: ReactNode
  icon?: ReactNode
  tone?: Tone
  spark?: number[]
  to?: string
  hint?: string
}) {
  const theme = useTheme()
  const color = theme.palette[tone].main
  const body = (
    <CardContent sx={{ p: 2, '&:last-child': { pb: 2 } }}>
      <Stack direction="row" spacing={1.5} sx={{ alignItems: 'flex-start' }}>
        {icon ? (
          <Box
            sx={{
              width: 36,
              height: 36,
              borderRadius: 2,
              display: 'grid',
              placeItems: 'center',
              color,
              bgcolor: alpha(color, theme.palette.mode === 'dark' ? 0.16 : 0.1),
              flexShrink: 0,
              '& svg': { fontSize: 20 },
            }}
          >
            {icon}
          </Box>
        ) : null}
        <Box sx={{ minWidth: 0, flex: 1 }}>
          <Typography variant="body2" color="text.secondary" noWrap>
            {label}
          </Typography>
          <Typography variant="h5" sx={{ fontWeight: 400, lineHeight: 1.25, fontVariantNumeric: 'tabular-nums' }} noWrap>
            {value}
          </Typography>
          {caption ? (
            <Typography variant="caption" color="text.secondary" component="div" noWrap>
              {caption}
            </Typography>
          ) : null}
        </Box>
      </Stack>
      {spark && spark.length > 1 ? (
        <Box sx={{ mt: 1, mx: -0.5 }}>
          <SparkLineChart data={spark} height={36} area curve="natural" color={color} showHighlight showTooltip />
        </Box>
      ) : null}
    </CardContent>
  )
  const card = (
    <Card variant="outlined" sx={{ height: '100%', transition: 'border-color .2s', '&:hover': to ? { borderColor: color } : undefined }}>
      {to ? (
        <CardActionArea component={RouterLink} to={to} sx={{ height: '100%' }}>
          {body}
        </CardActionArea>
      ) : (
        body
      )}
    </Card>
  )
  return hint ? (
    <Tooltip title={hint} placement="top">
      {card}
    </Tooltip>
  ) : (
    card
  )
}
