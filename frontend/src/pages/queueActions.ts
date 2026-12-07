import { apiPost, waitForOp, type OpsAck, type Queue } from '../api/client'
import { useFeedback } from '../components/Feedback'
import { fmtNum } from '../lib/format'

export function useQueueActions(onDone: () => void) {
  const { notify, confirm } = useFeedback()

  const setPaused = async (q: Queue, paused: boolean) => {
    try {
      await apiPost('/api/queues/pause', { queue: q.name, paused })
      notify(paused ? `Queue ${q.name} paused — workers stop picking up its jobs` : `Queue ${q.name} resumed`, paused ? 'warning' : 'success')
      onDone()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }

  const purge = async (q: Queue) => {
    const ok = await confirm({
      title: `Purge ${q.name}?`,
      danger: true,
      confirmLabel: 'Move to dead letter',
      typeToConfirm: q.name,
      body: `All ${fmtNum(q.ready)} ready jobs in ${q.name} are moved to the dead letter queue (not deleted), where they can be inspected and replayed. Jobs still in Kafka (${fmtNum(q.kafka_backlog)}), running (${fmtNum(q.running)}) or scheduled are not touched — pause the queue first to stop new jobs arriving.`,
    })
    if (!ok) return
    try {
      const ack = await apiPost<OpsAck>('/api/queues/purge', { queue: q.name })
      notify(`Purging ${q.name}…`, 'info')
      const res = await waitForOp(ack.command_id, 60000)
      if (!res) notify('Purge is still running; check the audit log for the result', 'warning')
      else if (res.ok === false) notify(`Purge failed: ${String(res.error)}`, 'error')
      else notify(`${fmtNum(Number(res.dead_lettered || 0))} jobs moved from ${q.name} to the dead letter queue`)
      onDone()
    } catch (e) {
      notify((e as Error).message, 'error')
    }
  }

  return { setPaused, purge }
}
