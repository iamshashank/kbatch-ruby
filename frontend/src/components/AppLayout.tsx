import { useState, type ReactNode } from 'react'
import { Link as RouterLink, Outlet, useLocation } from 'react-router-dom'
import AppBar from '@mui/material/AppBar'
import Badge from '@mui/material/Badge'
import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import Divider from '@mui/material/Divider'
import Drawer from '@mui/material/Drawer'
import IconButton from '@mui/material/IconButton'
import List from '@mui/material/List'
import ListItemButton from '@mui/material/ListItemButton'
import ListItemIcon from '@mui/material/ListItemIcon'
import ListItemText from '@mui/material/ListItemText'
import ListSubheader from '@mui/material/ListSubheader'
import Stack from '@mui/material/Stack'
import Toolbar from '@mui/material/Toolbar'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import useMediaQuery from '@mui/material/useMediaQuery'
import { useTheme, type PaletteMode } from '@mui/material/styles'
import MenuIcon from '@mui/icons-material/Menu'
import ChevronLeftIcon from '@mui/icons-material/ChevronLeft'
import ChevronRightIcon from '@mui/icons-material/ChevronRight'
import DashboardOutlinedIcon from '@mui/icons-material/DashboardOutlined'
import InsightsOutlinedIcon from '@mui/icons-material/InsightsOutlined'
import ViewListOutlinedIcon from '@mui/icons-material/ViewListOutlined'
import PlayCircleOutlineIcon from '@mui/icons-material/PlayCircleOutlined'
import ScheduleOutlinedIcon from '@mui/icons-material/ScheduleOutlined'
import ReplayOutlinedIcon from '@mui/icons-material/ReplayOutlined'
import ReportOutlinedIcon from '@mui/icons-material/ReportOutlined'
import LayersOutlinedIcon from '@mui/icons-material/LayersOutlined'
import EventRepeatOutlinedIcon from '@mui/icons-material/EventRepeatOutlined'
import DnsOutlinedIcon from '@mui/icons-material/DnsOutlined'
import StreamOutlinedIcon from '@mui/icons-material/StreamOutlined'
import MonitorHeartOutlinedIcon from '@mui/icons-material/MonitorHeartOutlined'
import BalanceOutlinedIcon from '@mui/icons-material/BalanceOutlined'
import TuneOutlinedIcon from '@mui/icons-material/TuneOutlined'
import HistoryOutlinedIcon from '@mui/icons-material/HistoryOutlined'
import FiberManualRecordIcon from '@mui/icons-material/FiberManualRecord'
import DarkModeOutlinedIcon from '@mui/icons-material/DarkModeOutlined'
import LightModeOutlinedIcon from '@mui/icons-material/LightModeOutlined'
import type { Overview } from '../api/client'
import { useLive, usePoll } from '../hooks/live'
import { fmtNum } from '../lib/format'
import { BrandMark } from './BrandMark'

const DRAWER_WIDTH = 256
const DRAWER_WIDTH_COLLAPSED = 72
const NAV_COLLAPSED_KEY = 'kbatch_nav_collapsed'

type NavItem = { to: string; label: string; icon: ReactNode; badge?: (o: Overview) => { n: number; color: 'default' | 'error' | 'warning' | 'primary' | 'success' } | null }

const NAV: { title: string; items: NavItem[] }[] = [
  {
    title: 'Overview',
    items: [
      { to: '/', label: 'Dashboard', icon: <DashboardOutlinedIcon /> },
      { to: '/performance', label: 'Performance', icon: <InsightsOutlinedIcon /> },
    ],
  },
  {
    title: 'Jobs',
    items: [
      { to: '/queues', label: 'Queues', icon: <ViewListOutlinedIcon /> },
      { to: '/busy', label: 'Running', icon: <PlayCircleOutlineIcon />, badge: (o) => ({ n: o.census.running, color: 'success' }) },
      { to: '/scheduled', label: 'Scheduled', icon: <ScheduleOutlinedIcon />, badge: (o) => ({ n: o.census.scheduled, color: 'default' }) },
      { to: '/retries', label: 'Retries', icon: <ReplayOutlinedIcon />, badge: (o) => ({ n: o.census.retries, color: 'warning' }) },
      { to: '/dead', label: 'Dead letter', icon: <ReportOutlinedIcon />, badge: (o) => ({ n: o.census.dead, color: 'error' }) },
      { to: '/batches', label: 'Batches', icon: <LayersOutlinedIcon /> },
      { to: '/recurring', label: 'Recurring', icon: <EventRepeatOutlinedIcon /> },
    ],
  },
  {
    title: 'Platform',
    items: [
      { to: '/processes', label: 'Processes', icon: <DnsOutlinedIcon /> },
      { to: '/kafka', label: 'Kafka', icon: <StreamOutlinedIcon /> },
      {
        to: '/health',
        label: 'Health',
        icon: <MonitorHeartOutlinedIcon />,
        badge: (o) => {
          const crit = o.checks.filter((c) => c.level === 'critical').length
          const warn = o.checks.filter((c) => c.level === 'warning').length
          return crit ? { n: crit, color: 'error' } : warn ? { n: warn, color: 'warning' } : null
        },
      },
      { to: '/tenants', label: 'Tenants & fairness', icon: <BalanceOutlinedIcon /> },
      { to: '/config', label: 'Config', icon: <TuneOutlinedIcon /> },
      { to: '/audit', label: 'Audit log', icon: <HistoryOutlinedIcon /> },
    ],
  },
]

function readCollapsed(): boolean {
  try {
    return localStorage.getItem(NAV_COLLAPSED_KEY) === '1'
  } catch {
    return false
  }
}

function isActive(pathname: string, to: string) {
  if (to === '/') return pathname === '/'
  return pathname === to || pathname.startsWith(`${to}/`)
}

export function AppLayout({ mode, onToggleMode }: { mode: PaletteMode; onToggleMode: () => void }) {
  const theme = useTheme()
  const mobile = useMediaQuery(theme.breakpoints.down('md'))
  const [open, setOpen] = useState(false)
  const [collapsed, setCollapsed] = useState(readCollapsed)
  const location = useLocation()
  const { live, toggle } = useLive()
  const { data: overview } = usePoll<Overview>('/api/overview')

  const narrow = collapsed && !mobile
  const drawerWidth = narrow ? DRAWER_WIDTH_COLLAPSED : DRAWER_WIDTH
  const crit = overview?.checks.filter((c) => c.level === 'critical').length ?? 0

  const toggleCollapsed = () =>
    setCollapsed((prev) => {
      try {
        localStorage.setItem(NAV_COLLAPSED_KEY, prev ? '0' : '1')
      } catch {
        /* ignore */
      }
      return !prev
    })

  const drawer = (
    <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%' }}>
      <Toolbar sx={{ px: narrow ? 2 : 2.5, gap: 1.5 }}>
        <BrandMark size={32} />
        {!narrow ? (
          <Box sx={{ minWidth: 0 }}>
            <Typography variant="subtitle1" sx={{ lineHeight: 1.1, fontWeight: 500 }}>
              KBatch
            </Typography>
            <Typography variant="caption" color="text.secondary">
              v{window.__KB_VERSION__ || '2'} · Kafka + Redis jobs
            </Typography>
          </Box>
        ) : null}
      </Toolbar>
      <Divider />
      <Box sx={{ flex: 1, overflowY: 'auto', overflowX: 'hidden', py: 1 }}>
        {NAV.map((group) => (
          <List
            key={group.title}
            dense
            subheader={
              !narrow ? (
                <ListSubheader disableSticky sx={{ typography: 'overline', lineHeight: '32px', bgcolor: 'transparent', color: 'text.secondary', fontSize: '0.68rem' }}>
                  {group.title}
                </ListSubheader>
              ) : (
                <Divider sx={{ my: 1 }} />
              )
            }
          >
            {group.items.map((item) => {
              const b = overview && item.badge ? item.badge(overview) : null
              const showBadge = b && b.n > 0
              const button = (
                <ListItemButton
                  key={item.to}
                  component={RouterLink}
                  to={item.to}
                  selected={isActive(location.pathname, item.to)}
                  onClick={() => setOpen(false)}
                  sx={{ mx: 1, borderRadius: 6, minHeight: 40, px: narrow ? 1.5 : 2, justifyContent: narrow ? 'center' : 'flex-start' }}
                >
                  <ListItemIcon sx={{ minWidth: narrow ? 0 : 40, color: 'text.secondary' }}>
                    {narrow && showBadge ? (
                      <Badge variant="dot" color={b.color === 'default' ? 'primary' : b.color}>
                        {item.icon}
                      </Badge>
                    ) : (
                      item.icon
                    )}
                  </ListItemIcon>
                  {!narrow ? <ListItemText primary={item.label} slotProps={{ primary: { variant: 'body2', sx: { fontWeight: 500 } } }} /> : null}
                  {!narrow && showBadge ? (
                    <Chip size="small" label={fmtNum(b.n)} color={b.color} variant={b.color === 'default' ? 'outlined' : 'filled'} sx={{ height: 20, fontSize: '0.7rem' }} />
                  ) : null}
                </ListItemButton>
              )
              return narrow ? (
                <Tooltip key={item.to} title={item.label} placement="right">
                  {button}
                </Tooltip>
              ) : (
                button
              )
            })}
          </List>
        ))}
      </Box>
      {!mobile ? (
        <>
          <Divider />
          <Box sx={{ p: 1, display: 'flex', justifyContent: narrow ? 'center' : 'flex-end' }}>
            <Tooltip title={collapsed ? 'Expand navigation' : 'Collapse navigation'} placement="right">
              <IconButton size="small" onClick={toggleCollapsed}>
                {collapsed ? <ChevronRightIcon fontSize="small" /> : <ChevronLeftIcon fontSize="small" />}
              </IconButton>
            </Tooltip>
          </Box>
        </>
      ) : null}
    </Box>
  )

  const transition = theme.transitions.create(['width', 'margin'], {
    easing: theme.transitions.easing.sharp,
    duration: theme.transitions.duration.enteringScreen,
  })

  return (
    <Box sx={{ display: 'flex', minHeight: '100vh', bgcolor: 'background.default' }}>
      <AppBar position="fixed" sx={{ width: { md: `calc(100% - ${drawerWidth}px)` }, ml: { md: `${drawerWidth}px` }, transition }}>
        <Toolbar>
          {mobile ? (
            <IconButton edge="start" onClick={() => setOpen(true)} sx={{ mr: 1 }} aria-label="Open navigation">
              <MenuIcon />
            </IconButton>
          ) : null}
          <Typography variant="subtitle1" sx={{ flex: 1 }} color="text.secondary">
            Operations console
          </Typography>
          {overview ? (
            <Stack direction="row" spacing={1} sx={{ mr: 2, display: { xs: 'none', sm: 'flex' } }}>
              <Chip
                size="small"
                variant="outlined"
                label={`${fmtNum(overview.census.jobs_left)} jobs left`}
                component={RouterLink}
                to="/queues"
                clickable
              />
              <Chip
                size="small"
                variant="outlined"
                color={crit ? 'error' : 'success'}
                label={crit ? `${crit} critical` : 'Healthy'}
                component={RouterLink}
                to="/health"
                clickable
              />
            </Stack>
          ) : null}
          <Tooltip title={mode === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}>
            <IconButton onClick={onToggleMode} aria-label="Toggle dark mode" size="small" sx={{ mr: 1 }}>
              {mode === 'dark' ? <LightModeOutlinedIcon fontSize="small" /> : <DarkModeOutlinedIcon fontSize="small" />}
            </IconButton>
          </Tooltip>
          <Tooltip title={live ? 'Auto-refreshing every 5s' : 'Auto-refresh paused'}>
            <Button
              variant={live ? 'contained' : 'outlined'}
              color={live ? 'success' : 'inherit'}
              onClick={toggle}
              size="small"
              startIcon={<FiberManualRecordIcon sx={{ fontSize: 12, color: live ? undefined : 'text.disabled' }} />}
            >
              {live ? 'Live' : 'Paused'}
            </Button>
          </Tooltip>
        </Toolbar>
      </AppBar>

      <Box component="nav" sx={{ width: { md: drawerWidth }, flexShrink: { md: 0 }, transition }}>
        {mobile ? (
          <Drawer open={open} onClose={() => setOpen(false)} ModalProps={{ keepMounted: true }} sx={{ '& .MuiDrawer-paper': { width: DRAWER_WIDTH } }}>
            {drawer}
          </Drawer>
        ) : (
          <Drawer variant="permanent" open sx={{ '& .MuiDrawer-paper': { width: drawerWidth, boxSizing: 'border-box', overflowX: 'hidden', transition } }}>
            {drawer}
          </Drawer>
        )}
      </Box>

      <Box component="main" sx={{ flexGrow: 1, width: { md: `calc(100% - ${drawerWidth}px)` }, minWidth: 0, px: { xs: 2, md: 3 }, py: { xs: 2, md: 3 }, mt: 7, transition }}>
        <Box sx={{ maxWidth: 1600, mx: 'auto' }}>
          <Outlet />
        </Box>
      </Box>
    </Box>
  )
}
