import React, { useEffect, useState } from 'react'
import { NavLink } from 'react-router-dom'
import {
  Activity,
  Archive,
  ArrowLeftRight,
  Bell,
  Building2,
  Cpu,
  Database,
  FolderKanban,
  Globe,
  HardDrive,
  KeyRound,
  LayoutDashboard,
  LineChart,
  Lock,
  Menu,
  Moon,
  Search,
  Server,
  Settings,
  ShieldCheck,
  Sparkles,
  Sun,
  User,
  Users,
  X,
} from 'lucide-react'
import { Link } from 'react-router-dom'
import { useAuth } from '../context/AuthContext'
import { useWorkspace } from '../context/WorkspaceContext'

export interface NavItem {
  label: string
  to: string
  icon: React.ComponentType<{ className?: string }>
  phase?: string
}

export const NAV_ITEMS: NavItem[] = [
  { label: 'Overview', to: '/', icon: LayoutDashboard },
  { label: 'Organizations', to: '/organizations', icon: Building2 },
  { label: 'Projects', to: '/projects', icon: FolderKanban },
  { label: 'Clusters', to: '/clusters', icon: Server },
  { label: 'Nodes & Ops', to: '/nodes', icon: Cpu },
  { label: 'Backups & DR', to: '/backups', icon: Archive },
  { label: 'Shards', to: '/shards', icon: HardDrive },
  { label: 'Data Explorer', to: '/data', icon: Database },
  { label: 'Transactions', to: '/transactions', icon: ArrowLeftRight },
  { label: 'Intelligence', to: '/analytics', icon: LineChart },
  { label: 'AI Assistant', to: '/assistant', icon: Sparkles },
  { label: 'Alerts & Incidents', to: '/alerts', icon: Bell },
  { label: 'Monitoring', to: '/monitoring', icon: Activity },
  { label: 'Infrastructure', to: '/infrastructure', icon: Globe },
  { label: 'API & Integrations', to: '/integrations', icon: KeyRound },
  { label: 'Users & Teams', to: '/users', icon: Users },
  { label: 'Enterprise Identity', to: '/identity', icon: ShieldCheck },
  { label: 'KMS & Compliance', to: '/compliance', icon: Lock },
  { label: 'Security & Audit', to: '/security', icon: ShieldCheck },
  { label: 'Settings', to: '/settings', icon: Settings },
]

export function AppShell({ children }: { children: React.ReactNode }) {
  const { user, logout } = useAuth()
  const {
    orgs,
    projects,
    environments,
    activeOrgId,
    activeProjectId,
    activeEnvId,
    setActiveOrgId,
    setActiveProjectId,
    setActiveEnvId,
  } = useWorkspace()
  const [mobileOpen, setMobileOpen] = useState(false)
  const [dark, setDark] = useState(() => {
    const saved = localStorage.getItem('kvstore-theme')
    return saved ? saved === 'dark' : true
  })

  useEffect(() => {
    const root = document.documentElement
    if (dark) {
      root.classList.add('dark')
      localStorage.setItem('kvstore-theme', 'dark')
    } else {
      root.classList.remove('dark')
      localStorage.setItem('kvstore-theme', 'light')
    }
  }, [dark])

  const renderNav = (onNavigate?: () => void) => (
    <nav className="flex-1 space-y-0.5 overflow-y-auto px-3 py-4" aria-label="Primary Navigation">
      {NAV_ITEMS.map((item) => {
        const Icon = item.icon
        return (
          <NavLink
            key={item.to}
            to={item.to}
            end={item.to === '/'}
            onClick={onNavigate}
            className={({ isActive }) =>
              `flex items-center justify-between rounded-lg px-3 py-2 text-xs font-medium transition-colors ${
                isActive
                  ? 'bg-[#3978F6]/15 text-[#3978F6] dark:bg-[#3978F6]/20 dark:text-[#22D3EE]'
                  : 'text-slate-600 hover:bg-slate-100 hover:text-slate-900 dark:text-slate-400 dark:hover:bg-slate-800/70 dark:hover:text-slate-100'
              }`
            }
          >
            <span className="flex items-center gap-2.5">
              <Icon className="h-4 w-4 shrink-0" />
              <span>{item.label}</span>
            </span>
            {item.phase && (
              <span className="rounded bg-slate-100 px-1.5 py-0.5 text-[10px] text-slate-500 dark:bg-slate-800 dark:text-slate-500">
                {item.phase}
              </span>
            )}
          </NavLink>
        )
      })}
    </nav>
  )

  return (
    <div className="flex min-h-screen bg-slate-50 text-slate-900 dark:bg-[#0B1220] dark:text-[#E5E7EB]">
      {/* Desktop Sidebar */}
      <aside className="hidden w-64 shrink-0 flex-col border-r border-slate-200 bg-white dark:border-slate-800 dark:bg-[#101828] lg:flex">
        <div className="flex h-14 items-center gap-2.5 border-b border-slate-200 px-4 dark:border-slate-800">
          <div className="flex h-7 w-7 items-center justify-center rounded-lg bg-[#3978F6] text-xs font-bold text-white">
            KV
          </div>
          <div>
            <div className="text-sm font-semibold tracking-tight">KVStore Enterprise</div>
            <div className="text-[10px] text-slate-500 dark:text-slate-400">Control Room · v2</div>
          </div>
        </div>
        {renderNav()}
      </aside>

      {/* Mobile Drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-40 flex lg:hidden">
          <div
            className="fixed inset-0 bg-black/50"
            onClick={() => setMobileOpen(false)}
          />
          <aside className="relative z-50 flex w-64 flex-col border-r border-slate-200 bg-white dark:border-slate-800 dark:bg-[#101828]">
            <div className="flex h-14 items-center justify-between border-b border-slate-200 px-4 dark:border-slate-800">
              <span className="text-sm font-semibold">KVStore Enterprise</span>
              <button
                type="button"
                aria-label="Close navigation"
                onClick={() => setMobileOpen(false)}
                className="rounded p-1 text-slate-500 hover:bg-slate-100 dark:hover:bg-slate-800"
              >
                <X className="h-4 w-4" />
              </button>
            </div>
            {renderNav(() => setMobileOpen(false))}
          </aside>
        </div>
      )}

      {/* Main Content */}
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-14 items-center justify-between gap-3 border-b border-slate-200 bg-white/90 px-4 backdrop-blur dark:border-slate-800 dark:bg-[#101828]/90 lg:px-6">
          <div className="flex items-center gap-2">
            <button
              type="button"
              aria-label="Open navigation"
              onClick={() => setMobileOpen(true)}
              className="rounded-lg p-1.5 text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800 lg:hidden"
            >
              <Menu className="h-5 w-5" />
            </button>

            {/* Real Org / Project / Env Selectors */}
            <div className="hidden items-center gap-1.5 sm:flex">
              <select
                aria-label="Select organization"
                value={activeOrgId}
                onChange={(e) => setActiveOrgId(e.target.value)}
                className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-xs text-slate-700 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-200"
              >
                {orgs.length === 0 ? (
                  <option value="">No organizations</option>
                ) : (
                  orgs.map((o) => (
                    <option key={o.id} value={o.id}>
                      Org: {o.name}
                    </option>
                  ))
                )}
              </select>
              <select
                aria-label="Select project"
                value={activeProjectId}
                disabled={projects.length === 0}
                onChange={(e) => setActiveProjectId(e.target.value)}
                className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-xs text-slate-700 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-200"
              >
                {projects.length === 0 ? (
                  <option value="">No projects</option>
                ) : (
                  projects.map((p) => (
                    <option key={p.id} value={p.id}>
                      Project: {p.name}
                    </option>
                  ))
                )}
              </select>
              <select
                aria-label="Select environment"
                value={activeEnvId}
                disabled={environments.length === 0}
                onChange={(e) => setActiveEnvId(e.target.value)}
                className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-xs text-slate-700 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-200"
              >
                {environments.length === 0 ? (
                  <option value="">No envs</option>
                ) : (
                  environments.map((ev) => (
                    <option key={ev.id} value={ev.id}>
                      Env: {ev.name}
                    </option>
                  ))
                )}
              </select>
            </div>
          </div>

          <div className="flex items-center gap-2">
            {/* Global Search Placeholder */}
            <div className="hidden items-center gap-2 rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-xs text-slate-400 dark:border-slate-700 dark:bg-slate-900 md:flex">
              <Search className="h-3.5 w-3.5" />
              <span>Global search (Phase 2+)</span>
            </div>

            {/* Notification Placeholder */}
            <button
              type="button"
              disabled
              aria-label="Notifications (Phase 10)"
              title="Alert notifications arrive in Phase 10"
              className="rounded-lg p-2 text-slate-400 dark:text-slate-500"
            >
              <Bell className="h-4 w-4" />
            </button>

            {/* Theme Switcher */}
            <button
              type="button"
              aria-label="Toggle theme"
              onClick={() => setDark((d) => !d)}
              className="rounded-lg border border-slate-200 p-1.5 text-slate-600 hover:bg-slate-100 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
            >
              {dark ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
            </button>

            {/* Authenticated User Profile & Logout */}
            <Link
              to="/account"
              className="flex items-center gap-2 rounded-lg border border-slate-200 px-2.5 py-1 text-xs text-slate-700 hover:bg-slate-100 dark:border-slate-700 dark:text-slate-200 dark:hover:bg-slate-800"
            >
              <User className="h-3.5 w-3.5 text-[#3978F6]" />
              <span className="hidden sm:inline">{user ? user.name : 'Account'}</span>
            </Link>
            {user && (
              <button
                type="button"
                onClick={() => void logout()}
                className="rounded-lg border border-slate-200 px-2.5 py-1 text-xs text-slate-600 hover:bg-slate-100 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
              >
                Sign out
              </button>
            )}
          </div>
        </header>

        <main className="flex-1 p-4 lg:p-6">{children}</main>
      </div>
    </div>
  )
}
