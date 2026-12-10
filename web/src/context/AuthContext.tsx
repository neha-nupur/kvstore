import React, { createContext, useCallback, useContext, useEffect, useState } from 'react'
import {
  AuthUser,
  getMe,
  loginUser,
  logoutAllSessions,
  logoutUser,
  registerUser,
  verifyMFALogin,
} from '../api/auth'

interface AuthContextValue {
  user: AuthUser | null
  loading: boolean
  refreshUser: () => Promise<void>
  login: (email: string, password: string) => Promise<{ mfaRequired: boolean; mfaToken?: string }>
  verifyMFA: (mfaToken: string, code: string, recoveryCode?: string) => Promise<void>
  register: (email: string, name: string, password: string) => Promise<void>
  logout: () => Promise<void>
  logoutAll: () => Promise<void>
}

const AuthContext = createContext<AuthContextValue | null>(null)

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<AuthUser | null>(null)
  const [loading, setLoading] = useState(true)

  const refreshUser = useCallback(async () => {
    try {
      const me = await getMe()
      setUser(me)
    } catch {
      setUser(null)
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void refreshUser()
  }, [refreshUser])

  const login = async (email: string, password: string) => {
    const res = await loginUser({ email, password })
    if (res.mfa_required) {
      return { mfaRequired: true, mfaToken: res.mfa_token }
    }
    if (res.user) {
      setUser(res.user)
    }
    return { mfaRequired: false }
  }

  const verifyMFA = async (mfaToken: string, code: string, recoveryCode?: string) => {
    const res = await verifyMFALogin({
      mfa_token: mfaToken,
      code: code || undefined,
      recovery_code: recoveryCode || undefined,
    })
    setUser(res.user)
  }

  const register = async (email: string, name: string, password: string) => {
    const res = await registerUser({ email, name, password })
    setUser(res.user)
  }

  const logout = async () => {
    await logoutUser().catch(() => {})
    setUser(null)
  }

  const logoutAll = async () => {
    await logoutAllSessions().catch(() => {})
    setUser(null)
  }

  return (
    <AuthContext.Provider
      value={{ user, loading, refreshUser, login, verifyMFA, register, logout, logoutAll }}
    >
      {children}
    </AuthContext.Provider>
  )
}

export function useAuth() {
  const ctx = useContext(AuthContext)
  if (!ctx) throw new Error('useAuth must be used inside AuthProvider')
  return ctx
}
