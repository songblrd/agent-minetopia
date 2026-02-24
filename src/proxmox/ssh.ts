import { Client } from 'ssh2'
import type { ConnectConfig } from 'ssh2'
import fs from 'fs'

/**
 * SSH helper for running commands inside Proxmox LXC containers via `pct exec`.
 *
 * Required env vars:
 *   PROXMOX_HOST              Proxmox host (used as SSH host unless PROXMOX_SSH_HOST set)
 *   PROXMOX_SSH_USER          SSH user (default: root)
 *   PROXMOX_SSH_PASSWORD  OR
 *   PROXMOX_SSH_KEY_PATH      path to private key file
 *   PROXMOX_SSH_PORT          SSH port (default: 22)
 */
function sshConfig(): ConnectConfig {
  const config: ConnectConfig = {
    host:     process.env.PROXMOX_SSH_HOST || process.env.PROXMOX_HOST!,
    port:     Number(process.env.PROXMOX_SSH_PORT ?? 22),
    username: process.env.PROXMOX_SSH_USER ?? 'root',
  }
  if (process.env.PROXMOX_SSH_KEY_PATH) {
    config.privateKey = fs.readFileSync(process.env.PROXMOX_SSH_KEY_PATH)
  } else {
    config.password = process.env.PROXMOX_SSH_PASSWORD
  }
  return config
}

/** Run a shell command on the Proxmox host and return its combined stdout+stderr. */
export function sshExec(command: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const conn = new Client()
    let output = ''

    conn.on('ready', () => {
      conn.exec(command, { pty: false }, (err, stream) => {
        if (err) { conn.end(); return reject(err) }
        stream.on('data',         (d: Buffer) => { output += d.toString() })
        stream.stderr.on('data',  (d: Buffer) => { output += d.toString() })
        stream.on('close', (code: number) => {
          conn.end()
          if (code !== 0) {
            reject(new Error(`Command exited ${code}: ${command}\n${output}`))
          } else {
            resolve(output)
          }
        })
      })
    })

    conn.on('error', reject)
    conn.connect(sshConfig())
  })
}

/**
 * Run a command inside an LXC container via `pct exec`.
 * The script is base64-encoded before transmission so multi-line scripts,
 * quotes and special characters survive the SSH → pct exec → bash chain.
 */
export function pctExec(vmid: number, command: string): Promise<string> {
  const b64 = Buffer.from(command).toString('base64')
  return sshExec(`pct exec ${vmid} -- bash -c "echo ${b64} | base64 -d | bash"`)
}

/**
 * Stream lines from a command running inside an LXC container.
 * The connection is closed when the AbortSignal fires.
 * Optional `onClose` is called when the remote process exits (whether naturally
 * or because the signal fired) — use it to detect unexpected service shutdown.
 */
export function pctStream(
  vmid: number,
  command: string,
  onLine:  (line: string) => void,
  signal:  AbortSignal,
  onClose?: () => void,
): void {
  const conn = new Client()
  let closed = false

  const cleanup = () => {
    if (!closed) {
      closed = true
      try { conn.end() } catch { /* already closed */ }
      onClose?.()
    }
  }

  signal.addEventListener('abort', cleanup, { once: true })

  conn.on('ready', () => {
    conn.exec(`pct exec ${vmid} -- bash -c "echo ${Buffer.from(command).toString('base64')} | base64 -d | bash"`, { pty: false }, (err, stream) => {
      if (err) { cleanup(); return }

      let stdoutBuf = ''
      const processStdout = (chunk: Buffer) => {
        stdoutBuf += chunk.toString('utf8')
        const lines = stdoutBuf.split('\n')
        stdoutBuf = lines.pop() ?? ''
        lines.filter(Boolean).forEach(onLine)
      }

      // Drain stderr separately so it doesn't block the SSH stream, but do NOT
      // forward stderr lines to onLine — journalctl writes log entries on stdout
      // only; merging both streams into the same handler caused every line to
      // appear twice.
      stream.stderr.resume()

      stream.on('data',  processStdout)
      stream.on('close', cleanup)
    })
  })

  conn.on('error', cleanup)
  conn.connect(sshConfig())
}

/**
 * Write a Buffer as a file on the Proxmox host via SFTP.
 * Used to stage uploads before pushing them into an LXC with `pct push`.
 */
export function sftpWrite(remotePath: string, data: Buffer): Promise<void> {
  return new Promise((resolve, reject) => {
    const conn = new Client()

    conn.on('ready', () => {
      conn.sftp((err, sftp) => {
        if (err) { conn.end(); return reject(err) }

        const stream = sftp.createWriteStream(remotePath, { mode: 0o600 })
        stream.on('error', (e: Error) => { conn.end(); reject(e) })
        stream.on('close', () => { conn.end(); resolve() })
        stream.end(data)
      })
    })

    conn.on('error', reject)
    conn.connect(sshConfig())
  })
}
