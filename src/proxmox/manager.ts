import { pveGet, pvePost, pvePut, pveDelete, waitForTask } from './client'
import { pctExec, pctStream, sftpWrite, sshExec } from './ssh'
import { createLogger } from '../logger'
import { randomUUID } from 'crypto'

const log = createLogger('proxmox')

//  Config from env 
const PVE_NODE      = process.env.PROXMOX_NODE     || 'pve'
const PVE_STORAGE   = process.env.PROXMOX_STORAGE  || 'HDD-Pool'
const PVE_BRIDGE    = process.env.PROXMOX_BRIDGE   || 'vmbr0'
const PVE_TEMPLATE  = process.env.PROXMOX_TEMPLATE
  || 'local:vztmpl/ubuntu-22.04-standard_22.04-1_amd64.tar.zst'

/** Max total RAM (MB) allocated to a single host LXC before spawning a new one */
const LXC_MAX_RAM_MB   = parseInt(process.env.LXC_MAX_RAM_MB   || '16384', 10)
/** Disk size (GB) for a new host LXC */
const LXC_HOST_DISK_GB = parseInt(process.env.LXC_HOST_DISK_GB || '100',  10)
/** Extra RAM (MB) per server for JVM + OS overhead */
const JVM_OVERHEAD_MB  = parseInt(process.env.JVM_OVERHEAD_MB  || '512',  10)

// Provision mutex
// Serialises the find-LXC → reserve-RAM step so concurrent POST /create calls
// cannot both see the same empty LXC and double-book it.
let _provisionChain: Promise<void> = Promise.resolve()
function withProvisionLock<T>(fn: () => Promise<T>): Promise<T> {
  let release!: () => void
  const acquired = new Promise<void>(resolve => { release = resolve })
  const prev = _provisionChain
  _provisionChain = acquired
  return prev.then(() => fn()).finally(() => release())
}

// Tracks LXC's currently midprovisioning
const _provisioningLxcs = new Set<number>()

//  Types 
export type ServerType = 'vanilla' | 'paper' | 'purpur' | 'spigot' | 'fabric' | 'forge'

export interface ProvisionOptions {
  server_id:   string
  name:        string
  ram_mb:      number
  cpu_limit:   number   // e.g. 1.5 = 1.5 vCPU cores
  disk_gb:     number
  port:        number
  mc_version:  string
  server_type: ServerType
}

/**
 * JSON blob stored in the LXC description field for every host LXC.
 * Lets us rebuild serverIndex after agent restart without a DB.
 */
interface HostDesc {
  minetopia_host: true
  servers: Record<string, {
    server_id:    string
    name:         string
    ram_mb:       number
    cpu_limit:    number
    disk_gb:      number
    port:         number
    java_version: number   // major JRE version required (17 or 21)
    server_type:  string   // ServerType stored at provision time
    plan_name?:   string   // human-readable plan label (e.g. "Starter", "Pro")
  }>
}

//  Compound ID helpers 
// containerId throughout the system = "<vmid>:<server_id>"

function makeId(vmid: number | string, serverId: string): string {
  return `${vmid}:${serverId}`
}

function parseId(compoundId: string): { vmid: number; serverId: string } {
  const colon = compoundId.indexOf(':')
  if (colon === -1) throw new Error(`Invalid compoundId: "${compoundId}"`)
  return {
    vmid:     parseInt(compoundId.slice(0, colon), 10),
    serverId: compoundId.slice(colon + 1),
  }
}

/** systemd service name for a given server */
function svcName(serverId: string): string {
  return `mc-${serverId.slice(0, 20)}`
}

/** Working directory inside the LXC for a given server */
function workDir(serverId: string): string {
  return `/mcserver/${serverId}`
}

//  Low-level helpers 

async function getNextVmid(): Promise<number> {
  return pveGet<number>('/cluster/nextid')
}

/**
 * Return the absolute path of the correct java binary for a given major version.
 */
function javaExec(majorVersion: number): string {
  if (majorVersion >= 21) return '/usr/lib/jvm/java-21-openjdk-amd64/bin/java'
  return '/usr/lib/jvm/java-17-openjdk-amd64/bin/java'
}

//  Per-server-type download helpers 

/** Fetch latest stable Paper build download URL for a given MC version */
async function getPaperJarUrl(mcVersion: string): Promise<string> {
  const r = await fetch(`https://api.papermc.io/v2/projects/paper/versions/${mcVersion}/builds`)
  if (!r.ok) throw new Error(`PaperMC API: no builds for MC ${mcVersion}`)
  const { builds } = await r.json() as { builds: { build: number; channel: string }[] }
  const stable = [...builds].reverse().find(b => b.channel === 'default') ?? builds[builds.length - 1]
  if (!stable) throw new Error(`PaperMC: no builds for ${mcVersion}`)
  return `https://api.papermc.io/v2/projects/paper/versions/${mcVersion}/builds/${stable.build}/downloads/paper-${mcVersion}-${stable.build}.jar`
}

/** Purpur jar URL — always the latest build for the given MC version */
function getPurpurUrl(mcVersion: string): string {
  return `https://api.purpurmc.org/v2/purpur/${mcVersion}/latest/download`
}

/** Fetch latest stable Fabric installer version string */
async function getFabricInstallerVersion(): Promise<string> {
  const r = await fetch('https://meta.fabricmc.net/v2/versions/installer')
  if (!r.ok) throw new Error('Could not fetch Fabric installer versions')
  const versions = await r.json() as { version: string; stable: boolean }[]
  return (versions.find(v => v.stable) ?? versions[0]).version
}

/** Fetch the recommended (or latest) Forge installer URL for a given MC version */
async function getForgeInstallerUrl(mcVersion: string): Promise<string> {
  const r = await fetch('https://files.minecraftforge.net/net/minecraftforge/forge/promotions_slim.json')
  if (!r.ok) throw new Error('Could not fetch Forge promotions')
  const { promos } = await r.json() as { promos: Record<string, string> }
  const forgeVer = promos[`${mcVersion}-recommended`] ?? promos[`${mcVersion}-latest`]
  if (!forgeVer) throw new Error(`No Forge release for Minecraft ${mcVersion}`)
  return `https://maven.minecraftforge.net/net/minecraftforge/forge/${mcVersion}-${forgeVer}/forge-${mcVersion}-${forgeVer}-installer.jar`
}

type JarType = 'server.jar' | 'server-launch.jar' | 'forge'

interface ServerInstallInfo {
  /** Bash commands to run inside the LXC to download/build the server */
  installBash: string
  /** Which launch mode start.sh should use */
  jarType: JarType
  /** Java major version required */
  javaVersion: number
}

/**
 * Resolves the download/build steps and required Java version for every
 * supported server type. Fetches from upstream APIs as needed.
 */
async function resolveServerInstall(
  opts: ProvisionOptions,
  dir: string,
): Promise<ServerInstallInfo> {
  // Always derive Java version from Mojang's manifest (canonical per MC version)
  const manifest = await fetch(
    'https://piston-meta.mojang.com/mc/game/version_manifest_v2.json',
  ).then(r => r.json()) as any
  const entry = manifest.versions.find((v: any) => v.id === opts.mc_version)
  if (!entry) throw new Error(`Minecraft version "${opts.mc_version}" not found in Mojang manifest`)
  const meta = await fetch(entry.url).then(r => r.json()) as any
  const javaVersion: number = meta.javaVersion?.majorVersion ?? 21

  switch (opts.server_type) {
    case 'vanilla':
      return {
        installBash: `curl -fsSL "${meta.downloads.server.url}" -o ${dir}/server.jar`,
        jarType: 'server.jar',
        javaVersion,
      }
    case 'paper': {
      const url = await getPaperJarUrl(opts.mc_version)
      return {
        installBash: `curl -fsSL "${url}" -o ${dir}/server.jar`,
        jarType: 'server.jar',
        javaVersion,
      }
    }
    case 'purpur':
      return {
        installBash: `curl -fsSL "${getPurpurUrl(opts.mc_version)}" -o ${dir}/server.jar`,
        jarType: 'server.jar',
        javaVersion,
      }
    case 'spigot':
      return {
        // BuildTools compiles from source — takes a few minutes but is fully automated
        installBash: [
          `mkdir -p /tmp/buildtools-${opts.server_id}`,
          `cd /tmp/buildtools-${opts.server_id}`,
          `curl -fsSL "https://hub.spigotmc.org/jenkins/job/BuildTools/lastSuccessfulBuild/artifact/target/BuildTools.jar" -o BuildTools.jar`,
          `java -jar BuildTools.jar --rev ${opts.mc_version} --compile craftbukkit`,
          `cp spigot-*.jar ${dir}/server.jar 2>/dev/null || cp craftbukkit-*.jar ${dir}/server.jar`,
          `rm -rf /tmp/buildtools-${opts.server_id}`,
          `cd ${dir}`,
        ].join('\n'),
        jarType: 'server.jar',
        javaVersion,
      }
    case 'fabric': {
      const installerVer = await getFabricInstallerVersion()
      const installerUrl = `https://maven.fabricmc.net/net/fabricmc/fabric-installer/${installerVer}/fabric-installer-${installerVer}.jar`
      return {
        installBash: [
          `curl -fsSL "${installerUrl}" -o ${dir}/fabric-installer.jar`,
          `cd ${dir}`,
          `java -jar ${dir}/fabric-installer.jar server -mcversion ${opts.mc_version} -downloadMinecraft`,
        ].join('\n'),
        jarType: 'server-launch.jar',
        javaVersion,
      }
    }
    case 'forge': {
      const installerUrl = await getForgeInstallerUrl(opts.mc_version)
      return {
        installBash: [
          `curl -fsSL "${installerUrl}" -o ${dir}/forge-installer.jar`,
          `cd ${dir}`,
          `java -jar ${dir}/forge-installer.jar --installServer`,
          // Forge reads JVM args from user_jvm_args.txt
          `printf '%s\\n' '-Xmx${opts.ram_mb}M' '-Xms512M' > ${dir}/user_jvm_args.txt`,
        ].join('\n'),
        jarType: 'forge',
        javaVersion,
      }
    }
    default:
      throw new Error(`Unknown server type: ${opts.server_type}`)
  }
}

async function readDesc(vmid: number): Promise<Partial<HostDesc> & Record<string, any>> {
  try {
    const config = await pveGet<any>(`/nodes/${PVE_NODE}/lxc/${vmid}/config`)
    return JSON.parse(config.description || '{}')
  } catch (err) {
    return {}
  }
}

async function writeDesc(vmid: number, desc: object): Promise<void> {
  await pvePut(`/nodes/${PVE_NODE}/lxc/${vmid}/config`, {
    description: JSON.stringify(desc),
  })
}

/** Wait for LXC to reach a target status (up to maxWait ms) */
async function waitForLxcStatus(vmid: number, target: 'running' | 'stopped', maxWait = 60_000) {
  const deadline = Date.now() + maxWait
  while (Date.now() < deadline) {
    const s = await pveGet<any>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/current`)
    if (s.status === target) return
    await new Promise(r => setTimeout(r, 1_500))
  }
  throw new Error(`LXC ${vmid} did not reach status "${target}" within ${maxWait}ms`)
}

//  Host LXC management 

/**
 * Find a host LXC that has enough headroom for `neededRamMb`, or create one.
 */
async function findOrCreateHostLxc(neededRamMb: number): Promise<number> {
  const lxcs = await pveGet<any[]>(`/nodes/${PVE_NODE}/lxc`)

  for (const lxc of lxcs) {
    const vmid = parseInt(lxc.vmid, 10)
    if (_provisioningLxcs.has(vmid)) continue // skip LXC's currently mid-provisioning
    const desc = await readDesc(vmid)
    if (!desc.minetopia_host) continue

    const usedRam = Object.values(desc.servers ?? {}).reduce(
      (sum: number, s: any) => sum + (s.ram_mb ?? 0) + JVM_OVERHEAD_MB,
      0,
    )

    if (usedRam + neededRamMb + JVM_OVERHEAD_MB <= LXC_MAX_RAM_MB) {
      const status = await pveGet<any>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/current`)
      if (status.status !== 'running') {
        const upid = await pvePost<string>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/start`)
        await waitForTask(PVE_NODE, upid)
        await waitForLxcStatus(vmid, 'running')
        await new Promise(r => setTimeout(r, 3_000))
      }
      return vmid
    }
  }

  

  

  return createHostLxc()
}

/** Create a fresh host LXC and install Java 17 + 21. Returns the VMID. */
async function createHostLxc(): Promise<number> {
  const vmid = await getNextVmid()
  const hostDesc: HostDesc = { minetopia_host: true, servers: {} }

  const createUpid = await pvePost<string>(`/nodes/${PVE_NODE}/lxc`, {
    vmid,
    hostname:     `mc-host-${vmid}`,
    ostemplate:   PVE_TEMPLATE,
    storage:      PVE_STORAGE,
    rootfs:       `${PVE_STORAGE}:${LXC_HOST_DISK_GB}`,
    net0:         `name=eth0,bridge=${PVE_BRIDGE},ip=dhcp`,
    nameserver:   '1.1.1.1',
    description:  JSON.stringify(hostDesc),
    onboot:       1,
    unprivileged: 1,
    start:        0,
    features:     'nesting=1',
  })
  await waitForTask(PVE_NODE, createUpid)

  const startUpid = await pvePost<string>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/start`)
  await waitForTask(PVE_NODE, startUpid)
  await waitForLxcStatus(vmid, 'running')
  await new Promise(r => setTimeout(r, 4_000))

  await pctExec(vmid, `
    set -e
    export DEBIAN_FRONTEND=noninteractive
    apt-get update  -qq
    apt-get install -y -qq openjdk-17-jre-headless openjdk-21-jre-headless curl git
  `)

  log.info(`Created host LXC ${vmid}`)
  return vmid
}

/** Recalculate total cgroup RAM + CPU for a host LXC from its server list. */
async function updateHostLxcLimits(vmid: number, desc: Partial<HostDesc>): Promise<void> {
  const servers = Object.values(desc.servers ?? {})
  if (servers.length === 0) return

  const totalRam = servers.reduce(
    (sum: number, s: any) => sum + (s.ram_mb ?? 0) + JVM_OVERHEAD_MB,
    0,
  )
  const totalCpu = servers.reduce(
    (sum: number, s: any) => sum + (s.cpu_limit ?? 1),
    0,
  )

  await pvePut(`/nodes/${PVE_NODE}/lxc/${vmid}/config`, {
    memory:   totalRam,
    cpulimit: Math.max(1, totalCpu),
    cores:    Math.max(1, Math.ceil(totalCpu)),
  })
}

//  Core operations 

/**
 * Provision a Minecraft server inside a (shared) host LXC.
 * Returns compound containerId: "<vmid>:<server_id>"
 */
export async function provisionServer(opts: ProvisionOptions): Promise<string> {
  const dir = workDir(opts.server_id)
  const { installBash, jarType, javaVersion } = await resolveServerInstall(opts, dir)
  const svc  = svcName(opts.server_id)
  const java = javaExec(javaVersion)

  //  Atomic: find a host LXC with headroom and immediately reserve the RAM 
  // The lock ensures no concurrent provisioning can pick the same LXC before
  // this server's entry is written back to the description.
  const vmid = await withProvisionLock(async () => {
    const id = await findOrCreateHostLxc(opts.ram_mb)
    const desc = await readDesc(id) as HostDesc
    if (!desc.minetopia_host) (desc as any).minetopia_host = true
    if (!desc.servers) desc.servers = {}
    // Write a lightweight reservation — updated with full details after install
    desc.servers[opts.server_id] = {
      server_id:    opts.server_id,
      name:         opts.name,
      ram_mb:       opts.ram_mb,
      cpu_limit:    opts.cpu_limit,
      disk_gb:      opts.disk_gb,
      port:         opts.port,
      java_version: javaVersion,
      server_type:  opts.server_type,
    }
    await writeDesc(id, desc)
    await updateHostLxcLimits(id, desc)
    return id
  })
  // 

  //Mark this LXC as currently provisioning
  _provisioningLxcs.add(vmid)
  try {
  // Build the exec line for start.sh based on jar type.
  // For Forge, start.sh resolves the unix_args.txt path at runtime using bash command
  // substitution — the quoted heredoc preserves the $(...) and ${...} literally.
  let execLine: string
  if (jarType === 'server-launch.jar') {
    execLine = `exec ${java} -Xmx${opts.ram_mb}M -Xms512M -jar ${dir}/server-launch.jar nogui <&3`
  } else if (jarType === 'forge') {
    execLine = [
      `UNIX_ARGS=$(ls ${dir}/libraries/net/minecraftforge/forge/*/unix_args.txt 2>/dev/null | head -1)`,
      `exec ${java} -Xmx${opts.ram_mb}M -Xms512M @\${UNIX_ARGS} nogui <&3`,
    ].join('\n')
  } else {
    execLine = `exec ${java} -Xmx${opts.ram_mb}M -Xms512M -jar ${dir}/server.jar nogui <&3`
  }

  await pctExec(vmid, `
    set -e
    mkdir -p ${dir}
    ${installBash}
    echo "eula=true" > ${dir}/eula.txt
    mkfifo ${dir}/stdin 2>/dev/null || true

    # server.properties — set port so multiple servers on one LXC don't clash
    cat > ${dir}/server.properties << 'PROPS_EOF'
server-port=${opts.port}
online-mode=true
PROPS_EOF

    # start.sh — self-pipe trick keeps the FIFO open for in-game command input
    cat > ${dir}/start.sh << 'START_EOF'
#!/bin/bash
exec 3<>${dir}/stdin
${execLine}
START_EOF
    chmod +x ${dir}/start.sh

    cat > /etc/systemd/system/${svc}.service << 'SYSTEMD_EOF'
[Unit]
Description=Minecraft Server (${opts.server_id})
After=network.target

[Service]
WorkingDirectory=${dir}
ExecStart=${dir}/start.sh
KillMode=mixed
Restart=on-failure
RestartSec=5
StandardOutput=journal
StandardError=journal
SyslogIdentifier=${svc}

[Install]
WantedBy=multi-user.target
SYSTEMD_EOF

    systemctl daemon-reload
    systemctl enable ${svc}
  `)

  log.info(`Provisioned ${opts.server_type} server ${opts.server_id} on LXC ${vmid} (port ${opts.port})`)
  return makeId(vmid, opts.server_id)
  } finally {
  // Unmark this LXC as provisioning (even if install failed) so it can be reused
  _provisioningLxcs.delete(vmid)
}}

/**
 * Re-apply resource limits to host LXC.
 * Called once Minecraft logs "Done" — world gen is complete.
 */
export async function enforceResourceLimits(compoundId: string): Promise<void> {
  const { vmid } = parseId(compoundId)
  const desc = await readDesc(vmid) as HostDesc
  if (!desc.servers) return
  await updateHostLxcLimits(vmid, desc)
}

/**
 * Update a server's RAM and CPU allocation in both the host LXC desc
 * and the live LXC cgroup config.  Takes effect on the running container
 * immediately (cgroups); the new JVM heap (-Xmx) is picked up on next restart.
 */
export async function resizeServer(
  compoundId: string,
  ram_mb: number,
  cpu_limit: number,
  disk_gb?: number,
  plan_name?: string,
): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const desc = await readDesc(vmid) as HostDesc
  if (!desc.servers?.[serverId]) throw new Error(`Server ${serverId} not found in host LXC ${vmid}`)

  // Update in-desc record (Proxmox notes) with new resource allocation + plan label
  desc.servers[serverId].ram_mb    = ram_mb
  desc.servers[serverId].cpu_limit = cpu_limit
  if (disk_gb   !== undefined) desc.servers[serverId].disk_gb   = disk_gb
  if (plan_name !== undefined) desc.servers[serverId].plan_name = plan_name
  await writeDesc(vmid, desc)

  // Recompute and apply LXC cgroup limits summed across all servers on this host
  await updateHostLxcLimits(vmid, desc)
}

/** Start the MC service (and the LXC if stopped) */
export async function startContainer(compoundId: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const s = await pveGet<any>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/current`)

  if (s.status !== 'running') {
    const upid = await pvePost<string>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/start`)
    await waitForTask(PVE_NODE, upid)
    await waitForLxcStatus(vmid, 'running')
    await new Promise(r => setTimeout(r, 2_000))
  }

  // Rewrite start.sh on every boot — picks up correct java binary, memory,
  // and handles each server type (vanilla/paper/purpur/spigot vs fabric vs forge).
  const dir        = workDir(serverId)
  const desc       = await readDesc(vmid) as HostDesc
  const ramMb      = desc.servers?.[serverId]?.ram_mb       ?? 512
  const javaVer    = desc.servers?.[serverId]?.java_version ?? 21
  const serverType = desc.servers?.[serverId]?.server_type  ?? 'vanilla'
  const java       = javaExec(javaVer)

  if (serverType === 'forge') {
    // Forge resolves unix_args.txt path at runtime via $(...)
    await pctExec(vmid, `
      printf '%s\n' '-Xmx${ramMb}M' '-Xms512M' > ${dir}/user_jvm_args.txt
      cat > ${dir}/start.sh << 'START_EOF'
#!/bin/bash
exec 3<>${dir}/stdin
UNIX_ARGS=$(ls ${dir}/libraries/net/minecraftforge/forge/*/unix_args.txt 2>/dev/null | head -1)
exec ${java} -Xmx${ramMb}M -Xms512M @\${UNIX_ARGS} nogui <&3
START_EOF
      chmod +x ${dir}/start.sh
    `)
  } else if (serverType === 'fabric') {
    await pctExec(vmid, `
      cat > ${dir}/start.sh << 'START_EOF'
#!/bin/bash
exec 3<>${dir}/stdin
exec ${java} -Xmx${ramMb}M -Xms512M -jar ${dir}/server-launch.jar nogui <&3
START_EOF
      chmod +x ${dir}/start.sh
    `)
  } else {
    // vanilla / paper / purpur / spigot — all use server.jar
    await pctExec(vmid, `
      cat > ${dir}/start.sh << 'START_EOF'
#!/bin/bash
exec 3<>${dir}/stdin
exec ${java} -Xmx${ramMb}M -Xms512M -jar ${dir}/server.jar nogui <&3
START_EOF
      chmod +x ${dir}/start.sh
    `)
  }

  await pctExec(vmid, `systemctl start ${svcName(serverId)}`)
}

/** Stop the MC service gracefully (LXC stays running) */
export async function stopContainer(compoundId: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  try {
    // Ask MC to save + stop cleanly via the stdin FIFO before systemd kills it
    const cmdB64 = Buffer.from('stop\n').toString('base64')
    await pctExec(vmid, `echo ${cmdB64} | base64 -d > ${workDir(serverId)}/stdin`)
    // Give MC up to 10s to exit on its own before systemd sends SIGTERM
    await new Promise(r => setTimeout(r, 10_000))
  } catch { /* FIFO may not exist if server never started cleanly */ }
  try {
    await pctExec(vmid, `systemctl stop ${svcName(serverId)}`)
  } catch { /* service may already be down */ }
}

/** Restart the MC service in-place (LXC stays up) */
export async function restartContainer(compoundId: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  await pctExec(vmid, `systemctl restart ${svcName(serverId)}`)
}

/**
 * Remove a MC server from its host LXC.
 * If it was the last server on that LXC, destroy the LXC entirely.
 */
export async function removeContainer(_serverId: string, compoundId: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const svc = svcName(serverId)
  const dir = workDir(serverId)

  try {
    await pctExec(vmid, `
      systemctl stop --kill-after=10s ${svc} || true
      systemctl disable ${svc} || true
      rm -f /etc/systemd/system/${svc}.service
      systemctl daemon-reload
      rm -rf ${dir}
    `)
  } catch { /* continue even if LXC is unreachable */ }

  const desc = await readDesc(vmid) as HostDesc
  if (desc.servers) {
    delete desc.servers[serverId]
    await writeDesc(vmid, desc)
  }

  const remaining = Object.keys(desc.servers ?? {}).length
  if (remaining === 0) {
    log.info(`Host LXC ${vmid} is empty — destroying it`)
    try {
      const stopUpid = await pvePost<string>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/stop`)
      await waitForTask(PVE_NODE, stopUpid)
    } catch { /* already stopped or never started */ }
    // Note: no extra params needed — DELETE on this endpoint destroys the LXC
    // and its rootfs by default. The bogus '?destroy=1' param was causing
    // Proxmox to reject the request with "unknown parameter".
    const delUpid = await pveDelete(`/nodes/${PVE_NODE}/lxc/${vmid}`)
    if (delUpid) await waitForTask(PVE_NODE, delUpid)
    log.info(`Host LXC ${vmid} destroyed`)
  } else {
    await updateHostLxcLimits(vmid, desc)
  }
}

/** MC service status mapped to ServerStatus enum */
export async function getContainerStatus(
  compoundId: string
): Promise<'running' | 'stopped' | 'starting' | 'error'> {
  const { vmid, serverId } = parseId(compoundId)
  try {
    const lxc = await pveGet<any>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/current`)
    if (lxc.status !== 'running') return 'stopped'
    const out = await pctExec(vmid, `systemctl is-active ${svcName(serverId)} || true`)
    const svc = out.trim()
    if (svc === 'active')       return 'running'
    if (svc === 'activating')   return 'starting'
    if (svc === 'failed')       return 'error'
    return 'stopped'
  } catch {
    return 'error'
  }
}

/**
 * Per-process CPU + RAM stats using the Java PID from systemd.
 * Falls back to zeros on any error.
 */
export async function getContainerStats(compoundId: string) {
  const { vmid, serverId } = parseId(compoundId)
  const svc = svcName(serverId)

  let cpuPercent = 0
  let ramUsedMb  = 0

  try {
    // CPU from Proxmox cgroup stats — accurate live sampling, no ps averaging bias
    const lxcStatus = await pveGet<any>(`/nodes/${PVE_NODE}/lxc/${vmid}/status/current`)
    cpuPercent = (lxcStatus.cpu ?? 0) * 100

    // RAM from per-process RSS — tracks only the Java heap, not total LXC overhead
    const dir    = workDir(serverId)
    // Match any java process in this server's working directory (works for all server types)
    const pidOut = await pctExec(vmid, `pgrep -f "${dir}" 2>/dev/null | head -1 || echo 0`)
    const pid    = parseInt(pidOut.trim(), 10)
    if (pid > 0) {
      const rssOut = await pctExec(vmid,
        `awk '/VmRSS/{print $2}' /proc/${pid}/status 2>/dev/null || echo 0`)
      ramUsedMb = Math.round(parseInt(rssOut.trim(), 10) / 1024)
    }
  } catch { /* return zeros */ }

  const desc       = await readDesc(vmid) as HostDesc
  const ramLimitMb = desc.servers?.[serverId]?.ram_mb ?? 0

  return {
    cpu_percent:      Math.round(cpuPercent * 100) / 100,
    ram_used_mb:      ramUsedMb,
    ram_limit_mb:     ramLimitMb,
    network_rx_bytes: 0,
    network_tx_bytes: 0,
  }
}

/**
 * Read server.properties from inside the LXC and return it as a key→value map.
 * Comment lines and blank lines are stripped; only actual key=value pairs returned.
 */
export async function getServerProperties(compoundId: string): Promise<Record<string, string>> {
  const { vmid, serverId } = parseId(compoundId)
  const file = `${workDir(serverId)}/server.properties`
  const raw  = await pctExec(vmid, `cat ${file} 2>/dev/null || true`)
  const props: Record<string, string> = {}
  for (const line of raw.split('\n')) {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith('#')) continue
    const eq = trimmed.indexOf('=')
    if (eq === -1) continue
    props[trimmed.slice(0, eq).trim()] = trimmed.slice(eq + 1)
  }
  return props
}

/**
 * Merge the provided key→value pairs into server.properties without touching
 * any keys not listed. We rewrite the whole file from the current on-disk
 * content to preserve comments and ordering.
 */
export async function setServerProperties(
  compoundId: string,
  updates: Record<string, string>,
): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const file = `${workDir(serverId)}/server.properties`

  // Read existing content preserving comments/blank lines
  const raw    = await pctExec(vmid, `cat ${file} 2>/dev/null || true`)
  const lines  = raw.split('\n')
  const seen   = new Set<string>()
  const result = lines.map(line => {
    const trimmed = line.trim()
    if (!trimmed || trimmed.startsWith('#')) return line
    const eq = trimmed.indexOf('=')
    if (eq === -1) return line
    const key = trimmed.slice(0, eq).trim()
    seen.add(key)
    if (key in updates) return `${key}=${updates[key]}`
    return line
  })
  // Append any keys that didn't exist yet
  for (const [key, val] of Object.entries(updates)) {
    if (!seen.has(key)) result.push(`${key}=${val}`)
  }

  // Write back via base64 to avoid shell quoting issues
  const content = result.join('\n')
  const b64     = Buffer.from(content).toString('base64')
  await pctExec(vmid, `echo ${b64} | base64 -d > ${file}`)
}

/** Stream logs for this server's systemd service via journalctl -f */
export async function streamLogs(
  compoundId: string,
  onLine:     (line: string) => void,
  signal:     AbortSignal,
  tailLines = 200,
  onClose?:  () => void,
): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  pctStream(
    vmid,
    `journalctl -u ${svcName(serverId)} --no-pager -o cat -n ${tailLines} -f`,
    onLine,
    signal,
    onClose,
  )
}

/**
 * On agent startup, scan all host LXCs and rebuild serverIndex.
 * Returns Map<server_id, compoundId>.
 */
export async function rebuildServerIndex(): Promise<Map<string, string>> {
  const index = new Map<string, string>()
  try {
    const lxcs = await pveGet<any[]>(`/nodes/${PVE_NODE}/lxc`)
    for (const lxc of lxcs) {
      const vmid = parseInt(lxc.vmid, 10)
      const desc = await readDesc(vmid)
      if (!desc.minetopia_host || !desc.servers) continue
      for (const serverId of Object.keys(desc.servers)) {
        index.set(serverId, makeId(vmid, serverId))
      }
    }
    log.info(`Rebuilt index: ${index.size} server(s)`)
  } catch (err: any) {
    log.error('Failed to rebuild server index:', err.message ?? err)
  }
  return index
}

/**
 * Send a command to a running Minecraft server via its stdin FIFO.
 * The FIFO is created by provisionServer and kept open by start.sh.
 */
export async function sendCommand(compoundId: string, command: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  // Base64-encode the command so any special chars survive the SSH chain
  const cmdB64 = Buffer.from(command + '\n').toString('base64')
  // Use > not >> — writing to a FIFO with O_APPEND can block indefinitely.
  // tail -f in start.sh is the continuous reader so this completes immediately.
  await pctExec(vmid, `echo ${cmdB64} | base64 -d > ${workDir(serverId)}/stdin`)
}

/**
 * Get the IPv4 address of a running LXC from the Proxmox interfaces API.
 * Retries for up to 20s to allow DHCP to complete.
 */
export async function getLxcIp(compoundId: string): Promise<string | null> {
  const { vmid } = parseId(compoundId)
  for (let attempt = 0; attempt < 10; attempt++) {
    try {
      const ifaces = await pveGet<any[]>(`/nodes/${PVE_NODE}/lxc/${vmid}/interfaces`)
      for (const iface of ifaces ?? []) {
        if (iface.name === 'lo') continue
        if (!iface.inet) continue
        // Strip CIDR (e.g. "192.168.86.123/24" → "192.168.86.123")
        return (iface.inet as string).split('/')[0]
      }
    } catch { /* LXC not ready yet */ }
    await new Promise(r => setTimeout(r, 2_000))
  }
  return null
}

/** Verify connectivity to Proxmox API on startup. */
export async function prewarmImage(): Promise<void> {
  try {
    const node = await pveGet<any>(`/nodes/${PVE_NODE}/status`)
    log.info(`Proxmox node "${PVE_NODE}" online — kernel ${node.kversion ?? '?'}`)
  } catch (err: any) {
    log.warn(`Could not reach Proxmox API: ${err.message ?? err}`)
  }
}

//  File Manager 

export interface FileEntry {
  name:  string
  dir:   boolean
  size:  number
  mtime: number
}

/**
 * Resolve a user-supplied relative path safely within a server's work directory.
 * Strips `..` traversal and only allows filesystem-safe characters in each segment.
 */
function safePath(serverId: string, relPath: string): string {
  const base = workDir(serverId)
  const clean = (relPath || '/')
    .replace(/\\/g, '/')
    .split('/')
    .filter(s => s && s !== '.')
    .map(seg => seg.replace(/[^a-zA-Z0-9._\-+ ()[\]]/g, ''))
    .filter(Boolean)
    .reduce((acc: string[], seg) => {
      if (seg !== '..') acc.push(seg)
      return acc
    }, [])
    .join('/')
  return clean ? `${base}/${clean}` : base
}

/** List a directory inside the server container. Dirs come first, then files, both sorted. */
export async function listFiles(compoundId: string, relPath: string): Promise<FileEntry[]> {
  const { vmid, serverId } = parseId(compoundId)
  const dir = safePath(serverId, relPath)
  // Python3 is available on Ubuntu 22.04. The Python code uses only single-quoted
  // strings so it embeds safely inside the bash double-quoted -c argument.
  const out = await pctExec(vmid, `python3 -c "import os,json,sys
p=sys.argv[1]
r=[]
try:
  for n in os.listdir(p):
    f=p+'/'+n
    try:
      s=os.stat(f,follow_symlinks=False)
      r.append({'name':n,'dir':os.path.isdir(f),'size':s.st_size,'mtime':int(s.st_mtime)})
    except:pass
except:pass
print(json.dumps(sorted(r,key=lambda x:(0 if x['dir'] else 1,x['name'].lower()))))" "${dir}" 2>/dev/null || echo '[]'
  `)
  try { return JSON.parse(out.trim()) } catch { return [] }
}

/** Read a text file; throws FILE_TOO_LARGE (>512 KB) or FILE_NOT_FOUND. */
export async function readFile(compoundId: string, relPath: string): Promise<string> {
  const { vmid, serverId } = parseId(compoundId)
  const file = safePath(serverId, relPath)
  const out = await pctExec(vmid, `
    if [ ! -f "${file}" ]; then echo '__NOT_FOUND__'; exit 0; fi
    size=$(stat -c %s "${file}" 2>/dev/null || echo 0)
    if [ "$size" -gt 524288 ]; then echo '__TOO_LARGE__'; exit 0; fi
    base64 -w 0 "${file}"
  `)
  const t = out.trim()
  if (t === '__NOT_FOUND__') throw new Error('FILE_NOT_FOUND')
  if (t === '__TOO_LARGE__') throw new Error('FILE_TOO_LARGE')
  return Buffer.from(t, 'base64').toString('utf8')
}

/** Write UTF-8 text content to a file, creating parent directories as needed. */
export async function writeFile(compoundId: string, relPath: string, content: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const file = safePath(serverId, relPath)
  const b64  = Buffer.from(content, 'utf8').toString('base64')
  await pctExec(vmid, `
    mkdir -p "$(dirname "${file}")"
    printf '%s' '${b64}' | base64 -d -w 0 > "${file}"
  `)
}

/** Create a directory (and any missing parents) inside the container. */
export async function createDir(compoundId: string, relPath: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const dir = safePath(serverId, relPath)
  await pctExec(vmid, `mkdir -p "${dir}"`)
}

/** Delete a file or directory. Refuses to delete the server root itself. */
export async function deleteEntry(compoundId: string, relPath: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const target = safePath(serverId, relPath)
  const root   = workDir(serverId)
  if (target === root) throw new Error('Cannot delete the server root directory')
  await pctExec(vmid, `rm -rf "${target}"`)
}

/** Rename/move a file or directory within the server's work directory. */
export async function renameEntry(compoundId: string, fromRel: string, toRel: string): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const from = safePath(serverId, fromRel)
  const to   = safePath(serverId, toRel)
  const root = workDir(serverId)
  if (from === root || to === root) throw new Error('Cannot move the server root directory')
  await pctExec(vmid, `mv "${from}" "${to}"`)
}

/**
 * Upload a file into the server's work directory.
 * Writes the buffer to a temp file on the Proxmox host via SFTP,
 * then uses `pct push` to move it into the LXC and cleans up.
 */
export async function uploadFile(
  compoundId: string,
  relPath:    string,
  data:       Buffer,
): Promise<void> {
  const { vmid, serverId } = parseId(compoundId)
  const dest = safePath(serverId, relPath)
  const tmp  = `/tmp/minetopia-upload-${randomUUID()}`
  try {
    await sftpWrite(tmp, data)
    // Ensure parent dir exists inside the LXC
    await pctExec(vmid, `mkdir -p "$(dirname "${dest}")"`)
    // pct push copies from Proxmox host filesystem into the LXC
    await sshExec(`pct push ${vmid} "${tmp}" "${dest}"`)
  } finally {
    // Always clean up the temp file, even on error
    try { await sshExec(`rm -f "${tmp}"`) } catch { /* best-effort */ }
  }
}
