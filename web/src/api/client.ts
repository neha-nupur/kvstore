export interface DBHealth {
  driver: string
  connected: boolean
  latency_ms: number
  migrations_applied: number
}

export interface HealthResponse {
  status: 'ok' | 'degraded' | string
  service: string
  api_version: string
  uptime_seconds: number
  timestamp: string
  database: DBHealth
}

export interface VersionResponse {
  service: string
  api_version: string
  version: string
  build_time: string
  go_version: string
}

export interface APIErrorResponse {
  error: {
    code: string
    message: string
    request_id?: string
  }
}

async function fetchJSON<T>(url: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(url, { signal })
  const data = await res.json().catch(() => null)
  if (!res.ok) {
    const msg =
      (data as APIErrorResponse | null)?.error?.message ||
      `Request failed with status ${res.status}`
    throw new Error(msg)
  }
  return data as T
}

export function getHealth(signal?: AbortSignal): Promise<HealthResponse> {
  return fetchJSON<HealthResponse>('/api/v2/health', signal)
}

export function getVersion(signal?: AbortSignal): Promise<VersionResponse> {
  return fetchJSON<VersionResponse>('/api/v2/version', signal)
}
