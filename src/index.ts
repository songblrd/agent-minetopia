import 'dotenv/config'
import http from 'http'
import express from 'express'
import { serverRouter, attachConsoleWss, reattachMonitor } from './routes/servers'
import { serverIndex } from './serverIndex'
import { authMiddleware } from './middleware/auth'
import { rebuildServerIndex, prewarmImage } from './proxmox/manager'
import { startWatchdog } from './watchdog'
import { createLogger } from './logger'

const log = createLogger('agent')

const app = express()
app.use(express.json())

// HTTP request logging
app.use((req, res, next) => {
  const start = Date.now()
  res.on('finish', () => {
    const ms = Date.now() - start
    log.info(`${req.method} ${req.path} ${res.statusCode} +${ms}ms`)
  })
  next()
})

// Abort requests that take longer than 30s (e.g. hung Docker call)
// Upload routes get a much longer timeout to handle large mod JARs.
app.use((_req, res, next) => {
  const limit = _req.path.endsWith('/files/upload') ? 600_000 : 30_000
  res.setTimeout(limit, () => {
    if (!res.headersSent) res.status(503).json({ error: 'Request timed out' })
  })
  next()
})

//  Auth guard for all routes 
app.use(authMiddleware)

//  Routes 
app.use('/servers', serverRouter)

app.get('/health', (_req, res) => res.json({ status: 'ok' }))

//  Start 
const PORT = Number(process.env.PORT) || 8080
const server = http.createServer(app)

// Attach WebSocket server for live console streaming
attachConsoleWss(server)

// Handle port conflicts before anything tries to listen
server.on('error', (err: NodeJS.ErrnoException) => {
  if (err.code === 'EADDRINUSE') {
    log.error(`Port ${PORT} is already in use. Kill the existing process and retry.`)
    process.exit(1)
  }
  throw err
})

// Rebuild serverIndex from Docker before accepting requests, and pre-warm image
Promise.all([
  rebuildServerIndex(),
  prewarmImage(),
]).then(async ([map]) => {
  map.forEach((containerId, serverId) => serverIndex.set(serverId, containerId))

  // Re-attach log monitors for servers already running so player tracking works
  const { getContainerStatus } = await import('./proxmox/manager')
  await Promise.allSettled(
    Array.from(map.entries()).map(async ([serverId, containerId]) => {
      try {
        const status = await getContainerStatus(containerId)
        if (status === 'running') {
          log.info(`Re-attaching monitor for existing server ${serverId}`)
          reattachMonitor(serverId, containerId)
        }
      } catch { /* best-effort */ }
    })
  )

  server.listen(PORT, '0.0.0.0', () => {
    log.info(`Listening on port ${PORT}`)
    startWatchdog()
  })
})
