/**
 * Zero-dependency structured logger with colored, timestamped output.
 *
 * Format: HH:MM:SS LEVEL  [module] message ...args
 *
 * Example:
 *   23:54:36 INFO  [agent]   Listening on port 8080
 *   23:54:40 WARN  [watchdog] abc123 exited unexpectedly (new state: stopped)
 *   23:54:40 ERROR [proxmox]  Failed to rebuild server index: connect ECONNREFUSED
 */

// ANSI escape codes
const R    = '\x1b[0m'   // reset
const DIM  = '\x1b[2m'
const BOLD = '\x1b[1m'
const CYAN   = '\x1b[36m'
const YELLOW = '\x1b[33m'
const RED    = '\x1b[31m'
const WHITE  = '\x1b[37m'

const LEVELS = {
  debug: { label: 'DEBUG', color: DIM + WHITE },
  info:  { label: 'INFO ', color: CYAN },
  warn:  { label: 'WARN ', color: YELLOW + BOLD },
  error: { label: 'ERROR', color: RED    + BOLD },
} as const

type Level = keyof typeof LEVELS

function timestamp(): string {
  return new Date().toTimeString().slice(0, 8)
}

function format(level: Level, module: string, msg: string, args: unknown[]): string {
  const { label, color } = LEVELS[level]
  const ts  = `${DIM}${timestamp()}${R}`
  const lv  = `${color}${label}${R}`
  // Pad module name to 8 chars so columns line up nicely
  const mod = `${DIM}[${module.padEnd(8)}]${R}`
  const extra = args.length
    ? ' ' + args.map(a => a instanceof Error ? a.message : typeof a === 'object' ? JSON.stringify(a) : String(a)).join(' ')
    : ''
  return `${ts} ${lv} ${mod} ${msg}${extra}`
}

function emit(level: Level, module: string, msg: string, args: unknown[]) {
  const line = format(level, module, msg, args)
  if (level === 'error') {
    process.stderr.write(line + '\n')
  } else {
    process.stdout.write(line + '\n')
  }
}

export interface Logger {
  debug: (msg: string, ...args: unknown[]) => void
  info:  (msg: string, ...args: unknown[]) => void
  warn:  (msg: string, ...args: unknown[]) => void
  error: (msg: string, ...args: unknown[]) => void
}

/**
 * Create a module-scoped logger.
 *
 * @example
 * const log = createLogger('proxmox')
 * log.info('Server provisioned', serverId, `port=${port}`)
 */
export function createLogger(module: string): Logger {
  return {
    debug: (msg, ...args) => emit('debug', module, msg, args),
    info:  (msg, ...args) => emit('info',  module, msg, args),
    warn:  (msg, ...args) => emit('warn',  module, msg, args),
    error: (msg, ...args) => emit('error', module, msg, args),
  }
}
