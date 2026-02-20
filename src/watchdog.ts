import { getContainerStatus } from './proxmox/manager'
import { serverIndex } from './serverIndex'
import { createLogger } from './logger'

const log = createLogger('watchdog')

type ContainerState = 'running' | 'stopped' | 'starting' | 'error'

// Tracks the last known state of each container so we can detect transitions
const previousStates = new Map<string, ContainerState>()

// Servers that were intentionally stopped/restarted — suppress the next
// negative state notification so a systemd 'failed' cleanup doesn't
// overwrite a clean 'stopped' status in the DB.
const intentionalTransitions = new Set<string>()

const API_URL          = process.env.API_URL          // e.g. http://127.0.0.1:3001
const AGENT_TOKEN      = process.env.AGENT_TOKEN
const WATCHDOG_INTERVAL = Number(process.env.WATCHDOG_INTERVAL_MS) || 30_000

// API callback
// Push a status change to the API so the DB and frontend stay up-to-date
// without waiting for the next frontend poll cycle.
async function notifyApi(serverId: string, status: ContainerState) {
  if (!API_URL || !AGENT_TOKEN) return
  try {
    const res = await fetch(`${API_URL}/internal/servers/${serverId}/status`, {
      method:  'POST',
      headers: {
        'Content-Type':  'application/json',
        'Authorization': `Bearer ${AGENT_TOKEN}`,
      },
      body:    JSON.stringify({ status }),
      signal:  AbortSignal.timeout(5_000),
    })
    if (!res.ok) {
      log.warn(`API rejected status update for ${serverId}: HTTP ${res.status}`)
    }
  } catch (err: any) {
    log.error(`Failed to notify API for ${serverId}:`, err.message)
  }
}

// Main check loop 
async function checkContainers() {
  if (serverIndex.size === 0) return

  for (const [serverId, containerId] of serverIndex.entries()) {
    try {
      const current = await getContainerStatus(containerId)
      const prev    = previousStates.get(serverId)

      if (prev === undefined) {
        // First check after startup — record state AND sync to DB so stale
        // states from before an agent restart are corrected immediately.
        previousStates.set(serverId, current)
        await notifyApi(serverId, current)
        continue
      }

      if (prev === current) continue // No change

      log.info(`${serverId}: ${prev} → ${current}`)
      previousStates.set(serverId, current)

      // If this transition was triggered intentionally (stop/restart command),
      // skip notifying the API — the route already called postStatus directly.
      if (intentionalTransitions.has(serverId)) {
        intentionalTransitions.delete(serverId)
        log.info(`${serverId}: intentional transition — skipping API notify`)
        continue
      }

      // Also skip stopped → error: this is a systemd artifact where the service
      // lingers in 'failed' state after an intentional systemctl stop.
      if (prev === 'stopped' && current === 'error') {
        log.info(`${serverId}: stopped → error (systemd cleanup noise) — skipping`)
        continue
      }

      // Unexpected exit: container died without an intentional stop/restart
      const wasActive   = prev === 'running' || prev === 'starting'
      const isInactive  = current === 'stopped' || current === 'error'

      if (wasActive && isInactive) {
        log.warn(`${serverId} exited unexpectedly — new state: ${current}`)
        await notifyApi(serverId, current)
      } else {
        // Normal transition (e.g. starting → running after a start command)
        await notifyApi(serverId, current)
      }

    } catch (err: any) {
      // Container may have been removed — don't log noise for missing containers
      if (!err.message?.includes('404') && !err.message?.includes('No such container')) {
        log.error(`Error checking ${serverId}:`, err.message)
      }
    }
  }
}

// Public API 

/**
 * Notify the watchdog that a server state was deliberately changed
 * (start/stop/restart) so it doesn't misfire an "unexpected exit" event.
 */
export function watchdogSetExpectedState(serverId: string, state: ContainerState) {
  previousStates.set(serverId, state)
  // Mark as intentional so the watchdog suppresses the next state notification
  intentionalTransitions.add(serverId)
}

/**
 * Start the container watchdog. Waits 5s after startup to let containers
 * settle before the first check, then runs every WATCHDOG_INTERVAL_MS.
 */
export function startWatchdog() {
  setTimeout(() => {
    checkContainers()
    setInterval(checkContainers, WATCHDOG_INTERVAL)
  }, 5_000)

  log.info(`Started — interval: ${WATCHDOG_INTERVAL / 1000}s`)
}
