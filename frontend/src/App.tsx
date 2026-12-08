import { useMemo, useState } from 'react'
import { BrowserRouter, Route, Routes } from 'react-router-dom'
import CssBaseline from '@mui/material/CssBaseline'
import { ThemeProvider, type PaletteMode } from '@mui/material/styles'
import { mountBase } from './api/client'
import { AppLayout } from './components/AppLayout'
import { FeedbackProvider } from './components/Feedback'
import { LiveProvider } from './hooks/live'
import { createAppTheme, readStoredMode, storeMode } from './theme'
import { DashboardPage } from './pages/DashboardPage'
import { PerformancePage } from './pages/PerformancePage'
import { QueuesPage } from './pages/QueuesPage'
import { QueueDetailPage } from './pages/QueueDetailPage'
import { BusyPage } from './pages/BusyPage'
import { ScheduledPage } from './pages/ScheduledPage'
import { DeadLetterPage } from './pages/DeadLetterPage'
import { BatchesPage } from './pages/BatchesPage'
import { BatchDetailPage } from './pages/BatchDetailPage'
import { RecurringPage } from './pages/RecurringPage'
import { ProcessesPage } from './pages/ProcessesPage'
import { KafkaPage } from './pages/KafkaPage'
import { HealthPage } from './pages/HealthPage'
import { TenantsPage } from './pages/TenantsPage'
import { ConfigPage } from './pages/ConfigPage'
import { AuditPage } from './pages/AuditPage'
import { NotFoundPage } from './pages/NotFoundPage'

export default function App() {
  const [mode, setMode] = useState<PaletteMode>(readStoredMode)
  const theme = useMemo(() => createAppTheme(mode), [mode])
  const toggleMode = () =>
    setMode((m) => {
      const next = m === 'dark' ? 'light' : 'dark'
      storeMode(next)
      return next
    })

  return (
    <ThemeProvider theme={theme}>
      <CssBaseline />
      <FeedbackProvider>
        <LiveProvider>
          <BrowserRouter basename={mountBase() || '/'}>
            <Routes>
              <Route element={<AppLayout mode={mode} onToggleMode={toggleMode} />}>
                <Route index element={<DashboardPage />} />
                <Route path="performance" element={<PerformancePage />} />
                <Route path="queues" element={<QueuesPage />} />
                <Route path="queues/:name" element={<QueueDetailPage />} />
                <Route path="busy" element={<BusyPage />} />
                <Route path="scheduled" element={<ScheduledPage kind="scheduled" />} />
                <Route path="retries" element={<ScheduledPage kind="retries" />} />
                <Route path="dead" element={<DeadLetterPage />} />
                <Route path="batches" element={<BatchesPage />} />
                <Route path="batches/:id" element={<BatchDetailPage />} />
                <Route path="recurring" element={<RecurringPage />} />
                <Route path="processes" element={<ProcessesPage />} />
                <Route path="kafka" element={<KafkaPage />} />
                <Route path="health" element={<HealthPage />} />
                <Route path="tenants" element={<TenantsPage />} />
                <Route path="config" element={<ConfigPage />} />
                <Route path="audit" element={<AuditPage />} />
                <Route path="*" element={<NotFoundPage />} />
              </Route>
            </Routes>
          </BrowserRouter>
        </LiveProvider>
      </FeedbackProvider>
    </ThemeProvider>
  )
}
