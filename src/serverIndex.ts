// Shared in-memory store of server_id → Docker container ID.
// Extracted to its own module to avoid circular dependencies between
// routes/servers.ts (which manages the index) and watchdog.ts
export const serverIndex = new Map<string, string>()
