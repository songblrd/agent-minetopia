import axios from 'axios'
import https from 'https'

/**
 * Proxmox REST API client.
 *
 * Auth: PVE API Token — set these env vars:
 *   PROXMOX_HOST         e.g. 192.168.86.50
 *   PROXMOX_TOKEN_ID     e.g. root@pam!minetopia
 *   PROXMOX_TOKEN_SECRET the UUID secret for that token
 */
const pve = axios.create({
  baseURL:    `https://${process.env.PROXMOX_HOST}:8006/api2/json`,
  headers:    { Authorization: `PVEAPIToken=${process.env.PROXMOX_TOKEN_ID}=${process.env.PROXMOX_TOKEN_SECRET}` },
  // Proxmox uses a self-signed cert by default — disable verification for internal use
  httpsAgent: new https.Agent({ rejectUnauthorized: false }),
  timeout:    30_000,
})

export async function pveGet<T = any>(path: string): Promise<T> {
  const { data } = await pve.get<{ data: T }>(path)
  return data.data
}

/** Proxmox POST endpoints expect application/x-www-form-urlencoded bodies */
export async function pvePost<T = any>(path: string, body?: Record<string, any>): Promise<T> {
  const params = new URLSearchParams()
  if (body) {
    for (const [k, v] of Object.entries(body)) {
      if (v !== undefined && v !== null) params.append(k, String(v))
    }
  }
  const { data } = await pve.post<{ data: T }>(path, params.toString(), {
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
  })
  return data.data
}

export async function pvePut(path: string, body?: Record<string, any>): Promise<void> {
  const params = new URLSearchParams()
  if (body) {
    for (const [k, v] of Object.entries(body)) {
      if (v !== undefined && v !== null) params.append(k, String(v))
    }
  }
  await pve.put(path, params.toString(), {
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
  })
}

export async function pveDelete(path: string): Promise<string | undefined> {
  const { data } = await pve.delete<{ data: any }>(path)
  return data.data // may return a UPID
}

/**
 * Poll a Proxmox task UPID until it completes.
 * Throws if the task exits with a non-OK status.
 */
export async function waitForTask(node: string, upid: string): Promise<void> {
  const encoded = encodeURIComponent(upid)
  for (;;) {
    const status = await pveGet<{ status: string; exitstatus?: string }>(
      `/nodes/${node}/tasks/${encoded}/status`
    )
    if (status.status === 'stopped') {
      if (status.exitstatus !== 'OK') {
        throw new Error(`Proxmox task failed: ${status.exitstatus} (${upid})`)
      }
      return
    }
    await new Promise(r => setTimeout(r, 1_000))
  }
}
