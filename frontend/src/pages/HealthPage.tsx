import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import List from '@mui/material/List'
import ListItem from '@mui/material/ListItem'
import ListItemText from '@mui/material/ListItemText'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'
import { Gauge, gaugeClasses } from '@mui/x-charts/Gauge'
import type { HealthView } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtDuration, fmtNum } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { ErrorBanner, HealthChecks, KV } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'

function Flag({ ok, good, bad }: { ok: boolean | null; good: string; bad: string }) {
  if (ok == null) return <Chip size="small" variant="outlined" label="unknown" />
  return <Chip size="small" color={ok ? 'success' : 'error'} variant={ok ? 'outlined' : 'filled'} label={ok ? good : bad} />
}

export function HealthPage() {
  const { data, error, loading } = usePoll<HealthView>('/api/health')
  const theme = useTheme()
  if (loading) return <LoadingBlock />
  if (!data) return <ErrorBanner error={error} />
  const r = data.redis as Record<string, string | number | boolean | undefined>
  const memPct = r.memory_used_pct != null ? Number(r.memory_used_pct) : null
  const policy = r.maxmemory_policy as string | undefined
  const crit = data.checks.filter((c) => c.level === 'critical').length
  const warn = data.checks.filter((c) => c.level === 'warning').length

  return (
    <>
      <PageHeader title="Health" subtitle="Durability and liveness checks. Anything critical here can cause lost or stuck jobs and should be fixed first." />
      <ErrorBanner error={error} />
      <Grid container spacing={2}>
        <Grid size={{ xs: 12, lg: 7 }}>
          <Card variant="outlined" sx={{ height: '100%' }}>
            <CardHeader
              title="Checks"
              action={
                <Chip
                  color={crit ? 'error' : warn ? 'warning' : 'success'}
                  label={crit ? `${crit} critical` : warn ? `${warn} warnings` : 'All good'}
                />
              }
              slotProps={{ title: { variant: 'h6' } }}
            />
            <CardContent sx={{ pt: 0 }}>
              <HealthChecks checks={data.checks} />
            </CardContent>
          </Card>
        </Grid>
        <Grid size={{ xs: 12, lg: 5 }}>
          <Card variant="outlined" sx={{ mb: 2 }}>
            <CardHeader title="Redis" subheader={`v${r.redis_version || '?'} · ${r.role || '?'} · updated ${fmtAgo(Number(r.captured_at_ms))}`} slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0, display: 'flex', gap: 3, alignItems: 'center', flexWrap: 'wrap' }}>
              {memPct != null ? (
                <Gauge
                  width={130}
                  height={130}
                  value={Math.round(memPct)}
                  innerRadius="75%"
                  cornerRadius="50%"
                  text={({ value }) => `${value}%`}
                  sx={{ [`& .${gaugeClasses.valueArc}`]: { fill: memPct > 85 ? theme.palette.error.main : memPct > 70 ? theme.palette.warning.main : theme.palette.success.main } }}
                />
              ) : null}
              <KV
                items={[
                  ['Memory', `${r.used_memory_human || '?'}${r.maxmemory_human && r.maxmemory !== '0' ? ` of ${r.maxmemory_human}` : ' (no limit)'}`],
                  ['Eviction policy', <Flag key="p" ok={policy ? policy === 'noeviction' : null} good="noeviction" bad={policy || '?'} />],
                  ['AOF persistence', <Flag key="a" ok={r.aof_enabled == null ? null : r.aof_enabled === '1'} good="enabled" bad="disabled" />],
                  ['Evicted keys', fmtNum(Number(r.evicted_keys || 0))],
                  ['Replicas', String(r.connected_slaves ?? '—')],
                  ['Clients', String(r.connected_clients ?? '—')],
                  ['Ops/sec', fmtNum(Number(r.instantaneous_ops_per_sec || 0))],
                  ['Uptime', r.uptime_in_seconds ? fmtDuration(Number(r.uptime_in_seconds) * 1000) : '—'],
                ]}
              />
            </CardContent>
          </Card>
          <Card variant="outlined">
            <CardHeader title="Recent alerts" slotProps={{ title: { variant: 'h6' } }} />
            <CardContent sx={{ pt: 0 }}>
              {data.alerts.length === 0 ? (
                <Typography variant="body2" color="text.secondary">
                  No alerts.
                </Typography>
              ) : (
                <List dense disablePadding>
                  {data.alerts.slice(0, 15).map((a, i) => {
                    const { type, at_ms, ...rest } = a as { type?: string; at_ms?: number }
                    return (
                      <ListItem key={i} disableGutters>
                        <ListItemText
                          primary={String(type || 'alert').replace(/_/g, ' ')}
                          secondary={`${fmtAgo(at_ms)} · ${Object.entries(rest).map(([k, v]) => `${k}=${typeof v === 'object' ? JSON.stringify(v) : String(v)}`).join(' ')}`}
                          slotProps={{ primary: { variant: 'body2', sx: { fontWeight: 500 } }, secondary: { variant: 'caption' } }}
                        />
                      </ListItem>
                    )
                  })}
                </List>
              )}
            </CardContent>
          </Card>
        </Grid>
      </Grid>
    </>
  )
}
