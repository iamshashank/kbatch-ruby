import { Fragment, useState } from 'react'
import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import Chip from '@mui/material/Chip'
import Collapse from '@mui/material/Collapse'
import Grid from '@mui/material/Grid'
import IconButton from '@mui/material/IconButton'
import Stack from '@mui/material/Stack'
import Table from '@mui/material/Table'
import TableBody from '@mui/material/TableBody'
import TableCell from '@mui/material/TableCell'
import TableContainer from '@mui/material/TableContainer'
import TableHead from '@mui/material/TableHead'
import TableRow from '@mui/material/TableRow'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'
import { BarChart } from '@mui/x-charts/BarChart'
import KeyboardArrowDownIcon from '@mui/icons-material/KeyboardArrowDown'
import KeyboardArrowRightIcon from '@mui/icons-material/KeyboardArrowRight'
import StreamOutlinedIcon from '@mui/icons-material/StreamOutlined'
import DnsOutlinedIcon from '@mui/icons-material/DnsOutlined'
import WarningAmberRoundedIcon from '@mui/icons-material/WarningAmberRounded'
import ErrorOutlineRoundedIcon from '@mui/icons-material/ErrorOutlineRounded'
import type { KafkaView, TopicHealth } from '../api/client'
import { usePoll } from '../hooks/live'
import { fmtAgo, fmtExact, fmtNum, fmtRetention } from '../lib/format'
import { PageHeader } from '../components/PageHeader'
import { StatTile } from '../components/StatTile'
import { ErrorBanner } from '../components/Common'
import { LoadingBlock } from '../components/LoadingBlock'
import { monoSx } from '../components/MonoLink'

function TopicRow({ t }: { t: TopicHealth }) {
  const [open, setOpen] = useState(false)
  const theme = useTheme()
  const warn = t.warnings || []
  return (
    <Fragment>
      <TableRow hover onClick={() => setOpen((o) => !o)} sx={{ cursor: 'pointer', '& > td': { borderBottom: open ? 'none' : undefined } }}>
        <TableCell padding="checkbox">
          <IconButton size="small">{open ? <KeyboardArrowDownIcon fontSize="small" /> : <KeyboardArrowRightIcon fontSize="small" />}</IconButton>
        </TableCell>
        <TableCell sx={monoSx}>{t.topic}</TableCell>
        <TableCell align="right" sx={{ fontWeight: 500 }}>
          {fmtNum(t.lag)}
        </TableCell>
        <TableCell align="right">{t.partitions}</TableCell>
        <TableCell align="right">
          {t.replication_factor}
          {t.under_replicated ? <Chip size="small" color="error" label={`${t.under_replicated} under-replicated`} sx={{ ml: 1, height: 20 }} /> : null}
        </TableCell>
        <TableCell align="right">{t.min_insync_replicas || '—'}</TableCell>
        <TableCell align="right">{fmtRetention(t.retention_ms)}</TableCell>
        <TableCell align="right" sx={{ color: t.expired ? 'error.main' : undefined }}>
          {t.expired ? fmtExact(t.expired) : '0'}
        </TableCell>
        <TableCell>
          {warn.length ? (
            <Tooltip title={warn.join(' · ')}>
              <Chip size="small" icon={<WarningAmberRoundedIcon />} color={t.expired ? 'error' : 'warning'} variant="outlined" label={`${warn.length} warning${warn.length === 1 ? '' : 's'}`} />
            </Tooltip>
          ) : (
            <Chip size="small" color="success" variant="outlined" label="OK" />
          )}
        </TableCell>
      </TableRow>
      <TableRow>
        <TableCell colSpan={9} sx={{ py: 0 }}>
          <Collapse in={open} unmountOnExit>
            <Box sx={{ py: 2 }}>
              {warn.map((w) => (
                <Typography key={w} variant="body2" color="warning.main" sx={{ mb: 0.5 }}>
                  • {w}
                </Typography>
              ))}
              <BarChart
                height={200}
                margin={{ left: 8, right: 8, top: 16, bottom: 8 }}
                xAxis={[{ data: t.partition_lag.map((p) => `p${p.partition}`), scaleType: 'band' }]}
                yAxis={[{ width: 48, valueFormatter: (v: number | null) => fmtNum(v ?? 0) }]}
                series={[{ data: t.partition_lag.map((p) => p.lag), label: 'Backlog', color: theme.palette.secondary.main }]}
                borderRadius={3}
                hideLegend
                grid={{ horizontal: true }}
              />
              <Table size="small">
                <TableHead>
                  <TableRow>
                    <TableCell>Partition</TableCell>
                    <TableCell align="right">Log start</TableCell>
                    <TableCell align="right">Committed</TableCell>
                    <TableCell align="right">Log end</TableCell>
                    <TableCell align="right">Backlog</TableCell>
                    <TableCell align="right">Expired unread</TableCell>
                  </TableRow>
                </TableHead>
                <TableBody>
                  {t.partition_lag.map((p) => (
                    <TableRow key={p.partition}>
                      <TableCell>{p.partition}</TableCell>
                      <TableCell align="right">{fmtExact(p.start)}</TableCell>
                      <TableCell align="right">{p.committed < 0 ? 'none' : fmtExact(p.committed)}</TableCell>
                      <TableCell align="right">{fmtExact(p.end)}</TableCell>
                      <TableCell align="right">{fmtExact(p.lag)}</TableCell>
                      <TableCell align="right" sx={{ color: p.expired ? 'error.main' : undefined }}>
                        {fmtExact(p.expired)}
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </Box>
          </Collapse>
        </TableCell>
      </TableRow>
    </Fragment>
  )
}

export function KafkaPage() {
  const { data, error, loading } = usePoll<KafkaView>('/api/kafka')
  if (loading) return <LoadingBlock />
  const topics = data?.topics || []
  const warnings = topics.filter((t) => (t.warnings || []).length).length

  return (
    <>
      <PageHeader title="Kafka" subtitle={`Backlog not yet pulled into Redis, per topic and partition, for consumer group ${data?.group || '—'}. Updated ${fmtAgo(data?.captured_at_ms)}.`} />
      <ErrorBanner error={error} />
      <Grid container spacing={2} sx={{ mb: 2 }}>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Total backlog" value={fmtNum(data?.total_lag)} caption="Committed to Kafka, waiting for a Redis window" icon={<StreamOutlinedIcon />} tone="secondary" />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Brokers" value={fmtNum(data?.brokers)} icon={<DnsOutlinedIcon />} />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile label="Topics with warnings" value={fmtNum(warnings)} icon={<WarningAmberRoundedIcon />} tone={warnings ? 'warning' : 'success'} />
        </Grid>
        <Grid size={{ xs: 12, sm: 6, md: 3 }}>
          <StatTile
            label="Expired before ingest"
            value={fmtExact(data?.total_expired ?? 0)}
            caption={data?.total_expired ? 'Records lost to retention — raise retention.ms' : 'No records lost to retention'}
            icon={<ErrorOutlineRoundedIcon />}
            tone={data?.total_expired ? 'error' : 'success'}
          />
        </Grid>
      </Grid>
      <Card variant="outlined">
        <TableContainer>
          <Table size="small">
            <TableHead>
              <TableRow>
                <TableCell padding="checkbox" />
                <TableCell>Topic</TableCell>
                <TableCell align="right">Backlog</TableCell>
                <TableCell align="right">Partitions</TableCell>
                <TableCell align="right">Replicas</TableCell>
                <TableCell align="right">Min ISR</TableCell>
                <TableCell align="right">Retention</TableCell>
                <TableCell align="right">Expired unread</TableCell>
                <TableCell>Status</TableCell>
              </TableRow>
            </TableHead>
            <TableBody>
              {topics.length === 0 ? (
                <TableRow>
                  <TableCell colSpan={9}>
                    <Stack sx={{ alignItems: 'center', py: 3 }}>
                      <Typography variant="body2" color="text.secondary">
                        No Kafka snapshot yet. The control plane refreshes it every 6 seconds.
                      </Typography>
                    </Stack>
                  </TableCell>
                </TableRow>
              ) : null}
              {topics.map((t) => (
                <TopicRow key={t.topic} t={t} />
              ))}
            </TableBody>
          </Table>
        </TableContainer>
      </Card>
    </>
  )
}
