import React, { createContext, useCallback, useContext, useEffect, useState } from 'react'
import {
  Environment,
  listEnvironments,
  listOrgs,
  listProjects,
  Organization,
  Project,
} from '../api/tenancy'

interface WorkspaceState {
  orgs: Organization[]
  projects: Project[]
  environments: Environment[]
  activeOrgId: string
  activeProjectId: string
  activeEnvId: string
  activeOrg: Organization | null
  activeProject: Project | null
  activeEnv: Environment | null
  loading: boolean
  setActiveOrgId: (id: string) => void
  setActiveProjectId: (id: string) => void
  setActiveEnvId: (id: string) => void
  refreshWorkspace: () => Promise<void>
}

const WorkspaceContext = createContext<WorkspaceState | null>(null)

export function WorkspaceProvider({ children }: { children: React.ReactNode }) {
  const [orgs, setOrgs] = useState<Organization[]>([])
  const [projects, setProjects] = useState<Project[]>([])
  const [environments, setEnvironments] = useState<Environment[]>([])
  const [activeOrgId, setActiveOrgIdState] = useState(() => localStorage.getItem('kv-org') || '')
  const [activeProjectId, setActiveProjectIdState] = useState(() => localStorage.getItem('kv-proj') || '')
  const [activeEnvId, setActiveEnvIdState] = useState(() => localStorage.getItem('kv-env') || '')
  const [loading, setLoading] = useState(true)

  const setActiveOrgId = (id: string) => {
    setActiveOrgIdState(id)
    localStorage.setItem('kv-org', id)
    setActiveProjectIdState('')
    localStorage.removeItem('kv-proj')
    setActiveEnvIdState('')
    localStorage.removeItem('kv-env')
  }

  const setActiveProjectId = (id: string) => {
    setActiveProjectIdState(id)
    localStorage.setItem('kv-proj', id)
    setActiveEnvIdState('')
    localStorage.removeItem('kv-env')
  }

  const setActiveEnvId = (id: string) => {
    setActiveEnvIdState(id)
    localStorage.setItem('kv-env', id)
  }

  const refreshWorkspace = useCallback(async () => {
    setLoading(true)
    try {
      const orgPage = await listOrgs(100, 0)
      setOrgs(orgPage.items)
      let nextOrgId = activeOrgId
      if (!orgPage.items.some((o) => o.id === nextOrgId)) {
        nextOrgId = orgPage.items[0]?.id ?? ''
        setActiveOrgIdState(nextOrgId)
      }
      if (!nextOrgId) {
        setProjects([])
        setEnvironments([])
        return
      }
      const projPage = await listProjects(nextOrgId, 100, 0)
      setProjects(projPage.items)
      let nextProjId = activeProjectId
      if (!projPage.items.some((p) => p.id === nextProjId)) {
        nextProjId = projPage.items[0]?.id ?? ''
        setActiveProjectIdState(nextProjId)
      }
      if (!nextProjId) {
        setEnvironments([])
        return
      }
      const envPage = await listEnvironments(nextOrgId, nextProjId, 100, 0)
      setEnvironments(envPage.items)
      if (!envPage.items.some((e) => e.id === activeEnvId)) {
        setActiveEnvIdState(envPage.items[0]?.id ?? '')
      }
    } catch {
      // Errors are surfaced cleanly by individual pages.
    } finally {
      setLoading(false)
    }
  }, [activeOrgId, activeProjectId, activeEnvId])

  useEffect(() => {
    void refreshWorkspace()
  }, [refreshWorkspace])

  return (
    <WorkspaceContext.Provider
      value={{
        orgs,
        projects,
        environments,
        activeOrgId,
        activeProjectId,
        activeEnvId,
        activeOrg: orgs.find((o) => o.id === activeOrgId) ?? null,
        activeProject: projects.find((p) => p.id === activeProjectId) ?? null,
        activeEnv: environments.find((e) => e.id === activeEnvId) ?? null,
        loading,
        setActiveOrgId,
        setActiveProjectId,
        setActiveEnvId,
        refreshWorkspace,
      }}
    >
      {children}
    </WorkspaceContext.Provider>
  )
}

export function useWorkspace() {
  const ctx = useContext(WorkspaceContext)
  if (!ctx) throw new Error('useWorkspace must be used inside WorkspaceProvider')
  return ctx
}
