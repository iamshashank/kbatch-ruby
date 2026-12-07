import { useState, type ReactNode } from 'react'
import Alert from '@mui/material/Alert'
import Box from '@mui/material/Box'
import Chip from '@mui/material/Chip'
import IconButton from '@mui/material/IconButton'
import List from '@mui/material/List'
import ListItem from '@mui/material/ListItem'
import ListItemIcon from '@mui/material/ListItemIcon'
import ListItemText from '@mui/material/ListItemText'
import Stack from '@mui/material/Stack'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import ContentCopyRoundedIcon from '@mui/icons-material/ContentCopyRounded'
import ErrorRoundedIcon from '@mui/icons-material/ErrorRounded'
import WarningRoundedIcon from '@mui/icons-material/WarningRounded'
import InfoRoundedIcon from '@mui/icons-material/InfoRounded'
import CheckCircleRoundedIcon from '@mui/icons-material/CheckCircleRounded'
import type { HealthCheck } from '../api/client'
import { monoSx } from './MonoLink'

export function ErrorBanner({ error }: { error: string | null }) {
  if (!error) return null
  return (
    <Alert severity="error" variant="outlined" sx={{ mb: 2 }}>
      Could not load data: {error}
    </Alert>
  )
}

export function CopyId({ value, display }: { value: string; display?: ReactNode }) {
  const [copied, setCopied] = useState(false)
  return (
    <Stack direction="row" spacing={0.25} sx={{ alignItems: 'center', minWidth: 0 }}>
      <Typography component="span" sx={{ ...monoSx, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }} title={value}>
        {display ?? value}
      </Typography>
      <Tooltip title={copied ? 'Copied' : 'Copy'}>
        <IconButton
          size="small"
          onClick={(e) => {
            e.stopPropagation()
            void navigator.clipboard?.writeText(value)
            setCopied(true)
            setTimeout(() => setCopied(false), 1200)
          }}
          sx={{ opacity: 0.6, '&:hover': { opacity: 1 } }}
        >
          <ContentCopyRoundedIcon sx={{ fontSize: 14 }} />
        </IconButton>
      </Tooltip>
    </Stack>
  )
}

export function JsonView({ value, maxHeight = 360 }: { value: unknown; maxHeight?: number }) {
  return (
    <Box
      component="pre"
      sx={{
        m: 0,
        p: 1.5,
        borderRadius: 1,
        bgcolor: 'action.hover',
        maxHeight,
        overflow: 'auto',
        fontSize: '0.8rem',
      }}
    >
      {typeof value === 'string' ? value : JSON.stringify(value, null, 2)}
    </Box>
  )
}

const LEVEL_ICON = {
  critical: <ErrorRoundedIcon color="error" />,
  warning: <WarningRoundedIcon color="warning" />,
  info: <InfoRoundedIcon color="info" />,
}

export function HealthChecks({ checks, dense }: { checks: HealthCheck[]; dense?: boolean }) {
  if (!checks.length) {
    return (
      <Stack direction="row" spacing={1.5} sx={{ alignItems: 'center', py: 1 }}>
        <CheckCircleRoundedIcon color="success" />
        <Typography variant="body2">All durability and liveness checks pass.</Typography>
      </Stack>
    )
  }
  return (
    <List dense={dense} disablePadding>
      {checks.map((c, i) => (
        <ListItem key={i} disableGutters sx={{ alignItems: 'flex-start' }}>
          <ListItemIcon sx={{ minWidth: 36, mt: 0.25 }}>{LEVEL_ICON[c.level]}</ListItemIcon>
          <ListItemText
            primary={c.message}
            secondary={c.area}
            slotProps={{ primary: { variant: 'body2' }, secondary: { variant: 'caption', sx: { textTransform: 'uppercase', letterSpacing: '0.06em' } } }}
          />
        </ListItem>
      ))}
    </List>
  )
}

export function RuntimeChip({ runtime }: { runtime?: string }) {
  if (!runtime) return null
  return (
    <Chip
      size="small"
      variant="outlined"
      label={runtime === 'go' ? 'Go' : runtime === 'ruby' ? 'Ruby' : runtime}
      color={runtime === 'go' ? 'info' : 'error'}
      sx={{ height: 20, fontSize: '0.7rem' }}
    />
  )
}

export function KV({ items }: { items: [string, ReactNode][] }) {
  return (
    <Box sx={{ display: 'grid', gridTemplateColumns: 'minmax(140px, max-content) 1fr', columnGap: 3, rowGap: 1 }}>
      {items.map(([k, v]) => (
        <Box key={k} sx={{ display: 'contents' }}>
          <Typography variant="body2" color="text.secondary">
            {k}
          </Typography>
          <Box sx={{ minWidth: 0, typography: 'body2' }}>{v}</Box>
        </Box>
      ))}
    </Box>
  )
}
