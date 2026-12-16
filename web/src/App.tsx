import React from 'react'
import { BrowserRouter, Navigate, Route, Routes } from 'react-router-dom'
import { AppShell } from './components/AppShell'
import { LoadingSkeleton } from './components/ui'
import { AuthProvider, useAuth } from './context/AuthContext'
import { WorkspaceProvider, useWorkspace } from './context/WorkspaceContext'
import { AccountPage } from './pages/AccountPage'
import { AlertsPage } from './pages/AlertsPage'
import { BackupsPage } from './pages/BackupsPage'
import { ClusterDetailPage } from './pages/ClusterDetailPage'
import { ClustersPage } from './pages/ClustersPage'
import { DataExplorerPage } from './pages/DataExplorerPage'
import { ForgotPasswordPage } from './pages/ForgotPasswordPage'
import { IntegrationsPage } from './pages/IntegrationsPage'
import { LoginPage } from './pages/LoginPage'
import { MonitoringPage } from './pages/MonitoringPage'
import { NodesPage } from './pages/NodesPage'
import { OrganizationDetailPage } from './pages/OrganizationDetailPage'
import { OrganizationsPage } from './pages/OrganizationsPage'
import { OverviewPage } from './pages/OverviewPage'
import { PlaceholderPage } from './pages/PlaceholderPage'
import { ProjectsPage } from './pages/ProjectsPage'
import { RegisterPage } from './pages/RegisterPage'
import { SecurityPage } from './pages/SecurityPage'
import { ShardsPage } from './pages/ShardsPage'
import { TeamsPage } from './pages/TeamsPage'

function SettingsRedirect() {
  const { activeOrgId } = useWorkspace()
  if (activeOrgId) {
    return <Navigate to={`/organizations/${activeOrgId}`} replace />
  }
  return <Navigate to="/organizations" replace />
}

function RequireAuth({ children }: { children: React.ReactNode }) {
  const { user, loading } = useAuth()
  if (loading) {
    return (
      <div className="flex min-h-screen items-center justify-center bg-slate-50 p-6 dark:bg-[#0B1220]">
        <div className="w-full max-w-sm">
          <LoadingSkeleton rows={3} />
        </div>
      </div>
    )
  }
  if (!user) {
    return <Navigate to="/login" replace />
  }
  return (
    <WorkspaceProvider>
      <AppShell>{children}</AppShell>
    </WorkspaceProvider>
  )
}

export function App() {
  return (
    <BrowserRouter>
      <AuthProvider>
        <Routes>
          <Route path="/login" element={<LoginPage />} />
          <Route path="/register" element={<RegisterPage />} />
          <Route path="/forgot-password" element={<ForgotPasswordPage />} />

          <Route path="/" element={<RequireAuth><OverviewPage /></RequireAuth>} />
          <Route path="/account" element={<RequireAuth><AccountPage /></RequireAuth>} />
          <Route path="/organizations" element={<RequireAuth><OrganizationsPage /></RequireAuth>} />
          <Route path="/organizations/:orgId" element={<RequireAuth><OrganizationDetailPage /></RequireAuth>} />
          <Route path="/projects" element={<RequireAuth><ProjectsPage /></RequireAuth>} />
          <Route path="/users" element={<RequireAuth><TeamsPage /></RequireAuth>} />
          <Route path="/security" element={<RequireAuth><SecurityPage /></RequireAuth>} />
          <Route path="/integrations" element={<RequireAuth><IntegrationsPage /></RequireAuth>} />
          <Route path="/settings" element={<RequireAuth><SettingsRedirect /></RequireAuth>} />

          <Route path="/clusters" element={<RequireAuth><ClustersPage /></RequireAuth>} />
          <Route path="/clusters/:clusterId" element={<RequireAuth><ClusterDetailPage /></RequireAuth>} />
          <Route path="/nodes" element={<RequireAuth><NodesPage /></RequireAuth>} />
          <Route path="/backups" element={<RequireAuth><BackupsPage /></RequireAuth>} />
          <Route path="/shards" element={<RequireAuth><ShardsPage /></RequireAuth>} />
          <Route path="/data" element={<RequireAuth><DataExplorerPage /></RequireAuth>} />
          <Route path="/transactions" element={<RequireAuth><DataExplorerPage initialTab="transactions" /></RequireAuth>} />
          <Route path="/analytics" element={<RequireAuth><PlaceholderPage title="Analytics" phase="Phase 8" description="Cross-cluster anomaly detection, Pearson RCA, and capacity forecasting will be implemented in Phase 8." /></RequireAuth>} />
          <Route path="/assistant" element={<RequireAuth><PlaceholderPage title="AI Assistant" phase="Phase 8" description="Tenant-aware natural-language operations assistant backed by live telemetry will be implemented in Phase 8." /></RequireAuth>} />
          <Route path="/alerts" element={<RequireAuth><AlertsPage /></RequireAuth>} />
          <Route path="/monitoring" element={<RequireAuth><MonitoringPage /></RequireAuth>} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Routes>
      </AuthProvider>
    </BrowserRouter>
  )
}

export default App
