import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// In development the dashboard talks to the API through Vite's proxy, so the same
// relative URLs (/api, /ws) work in dev and behind nginx in docker-compose.
const target = process.env.CW_API_URL || 'http://localhost:8000'

export default defineConfig({
  plugins: [vue()],
  server: {
    port: 5173,
    proxy: {
      '/api': { target, changeOrigin: true },
      '/ws': { target: target.replace(/^http/, 'ws'), ws: true },
    },
  },
  test: {
    environment: 'node',
    include: ['src/**/*.test.js'],
  },
})
