import { Router } from 'express'
import express from 'express'
import { WebSocketServer, WebSocket } from 'ws'
import { createLogger } from '../logger'

const log = createLogger('routes')
import {
  provisionServer,
  startContainer,
  stopContainer,
  restartContainer,
  removeContainer,
  getContainerStats,
  streamLogs,
  enforceResourceLimits,
  getLxcIp,
  sendCommand,
  getServerProperties,
  setServerProperties,
  listFiles,
  readFile,
  writeFile,
  createDir,
  deleteEntry,
  renameEntry,
  uploadFile,
  resizeServer,
} from '../proxmox/manager'
import { watchdogSetExpectedState } from '../watchdog'
import { serverIndex } from '../serverIndex'

export const serverRouter = Router()

/** POST status back to the API from the agent. Logs warnings on failure. */
async function postStatus(serverId: string, status: string, extra: Record<string, any> = {}) {
  try {
    const res = await fetch(
      `${process.env.API_URL}/internal/servers/${serverId}/status`,
      {
        method:  'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${process.env.AGENT_TOKEN}` },
        body:    JSON.stringify({ status, ...extra }),
        signal:  AbortSignal.timeout(5_000),
      },
    )
    if (!res.ok) {
      const body = await res.text().catch(() => '')
      log.warn(`postStatus ${serverId} → ${status}: HTTP ${res.status} ${body}`)
    } else {
      log.info(`postStatus ${serverId} → ${status}`)
    }
  } catch (err: any) {
    log.error(`postStatus ${serverId} → ${status} failed:`, err.message)
  }
}

// Track per-server log-stream AbortControllers so a new start cancels the old stream.
const serverMonitors = new Map<string, AbortController>()

// Track online players per server (Set of names ensures no double-count)
const onlinePlayers = new Map<string, Set<string>>()

function getPlayerCount(serverId: string): number {
  return onlinePlayers.get(serverId)?.size ?? 0
}

function getPlayerNames(serverId: string): string[] {
  return Array.from(onlinePlayers.get(serverId) ?? [])
}

/**
 * Watch container logs from startup through shutdown.
 * 1) Waits for "Done (...)" → posts `running`.
 * 2) Keeps the stream open — when journalctl exits (service stopped), posts `stopped`
 *    immediately instead of waiting up to 30 s for the watchdog.
 */
function watchUntilReady(serverId: string, containerId: string) {
  // Cancel any previous monitor for this server
  serverMonitors.get(serverId)?.abort()

  const ac = new AbortController()
  serverMonitors.set(serverId, ac)

  // Reset player list for this server on every fresh start
  onlinePlayers.set(serverId, new Set())

  // Abort after 10 minutes if the server never finishes starting
  const startupTimeout = setTimeout(() => ac.abort(), 10 * 60 * 1000)
  let serverIsRunning = false

  // tailLines=0 so we never pick up a stale "Done" line from a previous run
  streamLogs(
    containerId,
    async (line) => {
      // Track player join/leave events
      const players = onlinePlayers.get(serverId)!
      const joined = line.match(/\]: (\S+) joined the game$/)
      if (joined) players.add(joined[1])
      const left = line.match(/\]: (\S+) (?:left the game|lost connection)/)
      if (left) players.delete(left[1])

      if (!serverIsRunning && /Done \(\d/.test(line)) {
        clearTimeout(startupTimeout)
        serverIsRunning = true
        try { await enforceResourceLimits(containerId) } catch { /* best-effort */ }
        await postStatus(serverId, 'running')
        // Stream stays open — onClose below fires when service later exits
      }
    },
    ac.signal,
    0,
    async () => {
      // journalctl exited → service is no longer running
      serverMonitors.delete(serverId)
      onlinePlayers.set(serverId, new Set()) // clear player list
      if (ac.signal.aborted) return          // we aborted it deliberately — route handles status
      if (!serverIsRunning)   return          // server never reached "Done" — let catch block handle
      log.info(`${serverId}: stream closed — server stopped`)
      await postStatus(serverId, 'stopped')
      // Tell the watchdog the expected state so it doesn't overwrite with 'error'
      // (systemd marks the service as 'failed' after it exits with a non-zero code)
      watchdogSetExpectedState(serverId, 'stopped')
    },
  )
}

export function reattachMonitor(serverId: string, containerId: string) {
  // Called on agent startup for servers already running — reattach log stream
  // but don't post status (server is already running and API knows it)
  if (serverMonitors.has(serverId)) return // already watching
  onlinePlayers.set(serverId, new Set())
  const ac = new AbortController()
  serverMonitors.set(serverId, ac)
  streamLogs(
    containerId,
    (line) => {
      const players = onlinePlayers.get(serverId)!
      const joined = line.match(/\]: (\S+) joined the game$/)
      if (joined) players.add(joined[1])
      const left = line.match(/\]: (\S+) (?:left the game|lost connection)/)
      if (left) players.delete(left[1])
    },
    ac.signal,
    50, // pick up last 50 lines to re-learn who's already online
    async () => {
      serverMonitors.delete(serverId)
      onlinePlayers.set(serverId, new Set())
      if (ac.signal.aborted) return
      log.info(`${serverId}: stream closed — server stopped`)
      await postStatus(serverId, 'stopped')
      watchdogSetExpectedState(serverId, 'stopped')
    },
  )
}

// Register the watchUntilReady function as the auto-restart hook so the watchdog
// can start the log monitor after an unexpected crash recovery.

//  Create & install 
// Responds 202 immediately — provisioning (apt-get + jar download) runs in background
// and can take several minutes. Status updates are pushed to the API via postStatus().
serverRouter.post('/create', async (req, res) => {
  const opts = req.body
  res.status(202).json({ ok: true })

  ;(async () => {
    try {
      const containerId = await provisionServer(opts)
      serverIndex.set(opts.server_id, containerId)
      await startContainer(containerId)
      const lxcIp = await getLxcIp(containerId)
      await postStatus(opts.server_id, 'starting', lxcIp ? { lxc_ip: lxcIp } : {})
      watchUntilReady(opts.server_id, containerId)
    } catch (err: any) {
      log.error('Provision failed:', err?.message ?? err)
      await postStatus(opts.server_id, 'error')
    }
  })()
})

//  Start 
serverRouter.post('/:id/start', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  try {
    watchdogSetExpectedState(req.params.id, 'starting')
    await startContainer(containerId)
    watchUntilReady(req.params.id, containerId)
    res.json({ ok: true })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

//  Stop 
serverRouter.post('/:id/stop', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  try {
    // Abort the watchUntilReady monitor so its onClose doesn't double-post
    serverMonitors.get(req.params.id)?.abort()
    serverMonitors.delete(req.params.id)

    res.json({ ok: true }) // respond immediately — stop takes ~10s for graceful shutdown
    await stopContainer(containerId)
    // Verify the service actually stopped before trusting postStatus
    const { getContainerStatus } = await import('../proxmox/manager')
    const actualStatus = await getContainerStatus(containerId)
    const finalStatus  = (actualStatus === 'stopped' || actualStatus === 'error') ? 'stopped' : actualStatus
    await postStatus(req.params.id, finalStatus)
    watchdogSetExpectedState(req.params.id, 'stopped') // suppress watchdog's 'failed' noise
  } catch (err: any) {
    if (!res.headersSent) res.status(500).json({ error: err.message })
  }
})

//  Restart 
serverRouter.post('/:id/restart', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  try {
    watchdogSetExpectedState(req.params.id, 'starting')
    await restartContainer(containerId)
    watchUntilReady(req.params.id, containerId)
    res.json({ ok: true })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

//  Resize — update cgroup RAM/CPU limits (new JVM heap applies on next restart) 
serverRouter.post('/:id/resize', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const { ram_mb, cpu_limit, disk_gb, plan_name } = req.body as { ram_mb: number; cpu_limit: number; disk_gb?: number; plan_name?: string }
  if (!ram_mb || !cpu_limit) return res.status(400).json({ error: 'ram_mb and cpu_limit are required' })
  try {
    await resizeServer(containerId, ram_mb, cpu_limit, disk_gb, plan_name)
    res.json({ ok: true })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

//  Delete 
serverRouter.delete('/:id', async (req, res) => {
  const serverId    = req.params.id
  const containerId = serverIndex.get(serverId)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  try {
    // Abort any active log-stream monitor before touching the LXC
    serverMonitors.get(serverId)?.abort()
    serverMonitors.delete(serverId)
    onlinePlayers.delete(serverId)

    await removeContainer(serverId, containerId)
    serverIndex.delete(serverId)
    res.json({ ok: true })
  } catch (err: any) {
    log.error(`Delete failed for ${serverId}:`, err.message)
    res.status(500).json({ error: err.message })
  }
})

//  Properties 
serverRouter.get('/:id/properties', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  try {
    const props = await getServerProperties(containerId)
    res.json(props)
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

serverRouter.put('/:id/properties', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const updates = req.body as Record<string, string>
  if (!updates || typeof updates !== 'object') {
    return res.status(400).json({ error: 'Body must be a key→value object' })
  }
  try {
    await setServerProperties(containerId, updates)
    res.json({ ok: true })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

//  File Manager 
serverRouter.get('/:id/files', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const relPath = ((req.query as any).path as string) || '/'
  try {
    const entries = await listFiles(containerId, relPath)
    res.json(entries)
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

serverRouter.get('/:id/files/content', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const relPath = ((req.query as any).path as string) || ''
  if (!relPath) return res.status(400).json({ error: 'path is required' })
  try {
    const content = await readFile(containerId, relPath)
    res.json({ content })
  } catch (err: any) {
    if (err.message === 'FILE_TOO_LARGE') return res.status(413).json({ error: 'File is too large to edit in browser (max 512 KB)' })
    if (err.message === 'FILE_NOT_FOUND') return res.status(404).json({ error: 'File not found' })
    res.status(500).json({ error: err.message })
  }
})

serverRouter.put('/:id/files/content', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const { path: relPath, content } = req.body as { path: string; content: string }
  if (!relPath || content === undefined) return res.status(400).json({ error: 'path and content are required' })
  try {
    await writeFile(containerId, relPath, content)
    res.json({ ok: true })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

serverRouter.post('/:id/files/mkdir', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const { path: relPath } = req.body as { path: string }
  if (!relPath) return res.status(400).json({ error: 'path is required' })
  try {
    await createDir(containerId, relPath)
    res.json({ ok: true })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

serverRouter.delete('/:id/files', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const relPath = ((req.query as any).path as string) || ''
  if (!relPath) return res.status(400).json({ error: 'path is required' })
  try {
    await deleteEntry(containerId, relPath)
    res.json({ ok: true })
  } catch (err: any) {
    if (err.message.includes('Cannot delete')) return res.status(403).json({ error: err.message })
    res.status(500).json({ error: err.message })
  }
})

serverRouter.post('/:id/files/rename', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  const { from, to } = req.body as { from: string; to: string }
  if (!from || !to) return res.status(400).json({ error: 'from and to are required' })
  try {
    await renameEntry(containerId, from, to)
    res.json({ ok: true })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

// File upload — receives raw bytes as application/octet-stream
// ?path=relative/path/inside/server sets the destination
serverRouter.post(
  '/:id/files/upload',
  express.raw({ type: 'application/octet-stream', limit: '150mb' }),
  async (req, res) => {
    const containerId = serverIndex.get(req.params.id)
    if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
    const relPath = ((req.query as any).path as string) || ''
    if (!relPath) return res.status(400).json({ error: 'path query param is required' })
    if (!Buffer.isBuffer(req.body) || req.body.length === 0) {
      return res.status(400).json({ error: 'Empty or non-binary body' })
    }
    try {
      await uploadFile(containerId, relPath, req.body as Buffer)
      res.json({ ok: true })
    } catch (err: any) {
      res.status(500).json({ error: err.message })
    }
  },
)

//  Status 
serverRouter.get('/:id/status', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  try {
    const { getContainerStatus } = await import('../proxmox/manager')
    const status = await getContainerStatus(containerId)
    res.json({ status })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

//  Metrics 
serverRouter.get('/:id/metrics', async (req, res) => {
  const containerId = serverIndex.get(req.params.id)
  if (!containerId) return res.status(404).json({ error: 'Server not found on this node' })
  try {
    const { getContainerStatus } = await import('../proxmox/manager')
    const status = await getContainerStatus(containerId)
    if (status !== 'running') {
      return res.status(503).json({ error: 'Server not running', status })
    }
    const stats = await getContainerStats(containerId)
    const names = getPlayerNames(req.params.id)
    res.json({ ...stats, players_online: names.length, player_names: names })
  } catch (err: any) {
    res.status(500).json({ error: err.message })
  }
})

//  Console WebSocket 
// The panel connects to ws://node-ip:8080/servers/:id/console
// after authenticating via the token query param
export function attachConsoleWss(server: any) {
  const wss = new WebSocketServer({ server })

  // When the HTTP server fails to bind (e.g. EADDRINUSE), it re-emits on wss.
  // Suppress here so the real handler on http.Server takes over cleanly.
  wss.on('error', () => {})
  wss.on('connection', (ws: WebSocket, req) => {
    // URL pattern: /servers/<id>/console?token=<AGENT_TOKEN>
    const url = new URL(req.url!, `http://localhost`)

    // Only handle console connections; reject everything else
    if (!url.pathname.match(/^\/servers\/[^/]+\/console$/)) {
      ws.close(1008, 'Not Found')
      return
    }

    const token = url.searchParams.get('token')
    if (token !== process.env.AGENT_TOKEN) {
      ws.close(1008, 'Unauthorized')
      return
    }

    const parts = url.pathname.split('/')
    const serverId = parts[2] // /servers/<id>/console
    const containerId = serverIndex.get(serverId)

    if (!containerId) {
      ws.send(JSON.stringify({ type: 'error', message: 'Server not found' }))
      ws.close()
      return
    }

    const ac = new AbortController()

    streamLogs(containerId, (line) => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({ type: 'log', line }))
      }
    }, ac.signal)

    ws.on('message', async (raw) => {
      try {
        const msg = JSON.parse(raw.toString())
        if (msg.type === 'command' && typeof msg.cmd === 'string' && msg.cmd.trim()) {
          await sendCommand(containerId, msg.cmd.trim())
          ws.send(JSON.stringify({ type: 'log', line: `> ${msg.cmd.trim()}` }))
        }
      } catch { /* ignore malformed or failed commands */ }
    })

    ws.on('close', () => ac.abort())
    ws.on('error', () => ac.abort())
  })
}
