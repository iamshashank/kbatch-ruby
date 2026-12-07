import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  base: './',
  server: {
    proxy: { '/api': process.env.KBATCH_WEB_URL || 'http://127.0.0.1:9393' },
  },
  build: {
    outDir: '../lib/kbatch/web/public',
    emptyOutDir: true,
    sourcemap: false,
    chunkSizeWarningLimit: 1500,
  },
})
