import { FormEvent, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { Lock, ShieldCheck } from 'lucide-react'
import { useAuth } from '../context/AuthContext'
import { ErrorBanner } from '../components/ui'

export function LoginPage() {
  const { login, verifyMFA } = useAuth()
  const navigate = useNavigate()

  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [mfaToken, setMfaToken] = useState<string | null>(null)
  const [code, setCode] = useState('')
  const [useRecovery, setUseRecovery] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  const handleLogin = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    setBusy(true)
    try {
      const res = await login(email, password)
      if (res.mfaRequired && res.mfaToken) {
        setMfaToken(res.mfaToken)
      } else {
        navigate('/')
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Login failed')
    } finally {
      setBusy(false)
    }
  }

  const handleMFA = async (e: FormEvent) => {
    e.preventDefault()
    if (!mfaToken) return
    setError(null)
    setBusy(true)
    try {
      await verifyMFA(mfaToken, useRecovery ? '' : code, useRecovery ? code : '')
      navigate('/')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'MFA verification failed')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="flex min-h-screen items-center justify-center bg-slate-50 p-4 dark:bg-[#0B1220]">
      <div className="w-full max-w-md rounded-2xl border border-slate-200 bg-white p-6 shadow-lg dark:border-slate-800 dark:bg-[#101828]">
        <div className="mb-6 flex items-center gap-3">
          <div className="flex h-9 w-9 items-center justify-center rounded-xl bg-[#3978F6] text-sm font-bold text-white">
            KV
          </div>
          <div>
            <h1 className="text-base font-semibold">KVStore Enterprise</h1>
            <p className="text-xs text-slate-500 dark:text-slate-400">
              {mfaToken ? 'Two-Factor Authentication' : 'Sign in to Control Room'}
            </p>
          </div>
        </div>

        {error && <div className="mb-4"><ErrorBanner title="Authentication Error" message={error} /></div>}

        {!mfaToken ? (
          <form onSubmit={handleLogin} className="space-y-4">
            <div>
              <label className="mb-1 block text-xs font-medium">Email</label>
              <input
                type="email"
                required
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <div>
              <label className="mb-1 block text-xs font-medium">Password</label>
              <input
                type="password"
                required
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <button
              type="submit"
              disabled={busy}
              className="flex w-full items-center justify-center gap-2 rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
            >
              <Lock className="h-3.5 w-3.5" />
              {busy ? 'Signing in...' : 'Sign In'}
            </button>
          </form>
        ) : (
          <form onSubmit={handleMFA} className="space-y-4">
            <div>
              <label className="mb-1 block text-xs font-medium">
                {useRecovery ? 'Recovery Code (e.g. ABCDE-12345)' : '6-Digit TOTP Code'}
              </label>
              <input
                type="text"
                required
                value={code}
                onChange={(e) => setCode(e.target.value)}
                placeholder={useRecovery ? 'XXXXX-XXXXX' : '123456'}
                className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs dark:border-slate-700 dark:bg-slate-900"
              />
            </div>
            <button
              type="submit"
              disabled={busy}
              className="flex w-full items-center justify-center gap-2 rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white hover:bg-[#2d66db] disabled:opacity-50"
            >
              <ShieldCheck className="h-3.5 w-3.5" />
              {busy ? 'Verifying...' : 'Verify & Sign In'}
            </button>
            <button
              type="button"
              onClick={() => {
                setUseRecovery((u) => !u)
                setCode('')
              }}
              className="w-full text-center text-xs text-[#3978F6] hover:underline dark:text-[#22D3EE]"
            >
              {useRecovery ? 'Use authenticator TOTP code instead' : 'Use a recovery code instead'}
            </button>
          </form>
        )}

        <div className="mt-5 flex items-center justify-between border-t border-slate-200 pt-4 text-xs dark:border-slate-800">
          <Link to="/register" className="text-[#3978F6] hover:underline dark:text-[#22D3EE]">
            Create an account
          </Link>
          <Link to="/forgot-password" className="text-slate-500 hover:underline">
            Forgot password?
          </Link>
        </div>
      </div>
    </div>
  )
}
