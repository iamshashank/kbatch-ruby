import { createContext, useCallback, useContext, useState, type ReactNode } from 'react'
import Alert from '@mui/material/Alert'
import Button from '@mui/material/Button'
import Dialog from '@mui/material/Dialog'
import DialogActions from '@mui/material/DialogActions'
import DialogContent from '@mui/material/DialogContent'
import DialogContentText from '@mui/material/DialogContentText'
import DialogTitle from '@mui/material/DialogTitle'
import Snackbar from '@mui/material/Snackbar'
import TextField from '@mui/material/TextField'

type Severity = 'success' | 'info' | 'warning' | 'error'
type Toast = { id: number; message: string; severity: Severity }

type ConfirmOpts = {
  title: string
  body: ReactNode
  confirmLabel?: string
  danger?: boolean
  /** Require the operator to type this exact text before confirming. */
  typeToConfirm?: string
}

type FeedbackApi = {
  notify: (message: string, severity?: Severity) => void
  confirm: (opts: ConfirmOpts) => Promise<boolean>
}

const Ctx = createContext<FeedbackApi>({ notify: () => {}, confirm: async () => false })

export function FeedbackProvider({ children }: { children: ReactNode }) {
  const [toast, setToast] = useState<Toast | null>(null)
  const [dialog, setDialog] = useState<(ConfirmOpts & { resolve: (v: boolean) => void }) | null>(null)
  const [typed, setTyped] = useState('')

  const notify = useCallback((message: string, severity: Severity = 'success') => {
    setToast({ id: Date.now(), message, severity })
  }, [])

  const confirm = useCallback(
    (opts: ConfirmOpts) =>
      new Promise<boolean>((resolve) => {
        setTyped('')
        setDialog({ ...opts, resolve })
      }),
    [],
  )

  const close = (v: boolean) => {
    dialog?.resolve(v)
    setDialog(null)
  }

  const blocked = !!dialog?.typeToConfirm && typed.trim() !== dialog.typeToConfirm

  return (
    <Ctx.Provider value={{ notify, confirm }}>
      {children}
      <Snackbar
        key={toast?.id}
        open={!!toast}
        autoHideDuration={toast?.severity === 'error' ? 8000 : 4000}
        onClose={() => setToast(null)}
        anchorOrigin={{ vertical: 'bottom', horizontal: 'center' }}
      >
        {toast ? (
          <Alert severity={toast.severity} variant="filled" onClose={() => setToast(null)} sx={{ minWidth: 320 }}>
            {toast.message}
          </Alert>
        ) : undefined}
      </Snackbar>
      <Dialog open={!!dialog} onClose={() => close(false)} maxWidth="xs" fullWidth>
        {dialog ? (
          <>
            <DialogTitle>{dialog.title}</DialogTitle>
            <DialogContent>
              <DialogContentText component="div">{dialog.body}</DialogContentText>
              {dialog.typeToConfirm ? (
                <TextField
                  autoFocus
                  fullWidth
                  sx={{ mt: 2 }}
                  label={`Type "${dialog.typeToConfirm}" to confirm`}
                  value={typed}
                  onChange={(e) => setTyped(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' && !blocked) close(true)
                  }}
                />
              ) : null}
            </DialogContent>
            <DialogActions sx={{ px: 3, pb: 2 }}>
              <Button onClick={() => close(false)}>Cancel</Button>
              <Button variant="contained" color={dialog.danger ? 'error' : 'primary'} disabled={blocked} onClick={() => close(true)}>
                {dialog.confirmLabel || 'Confirm'}
              </Button>
            </DialogActions>
          </>
        ) : null}
      </Dialog>
    </Ctx.Provider>
  )
}

export function useFeedback() {
  return useContext(Ctx)
}
