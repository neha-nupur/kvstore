import { FormEvent, useState } from 'react'
import { Link } from 'react-router-dom'
import { confirmPasswordReset, requestPasswordReset } from '../api/auth'
import { ErrorBanner } from '../components/ui'

export function ForgotPasswordPage() {
  const [email, setEmail] = useState('')
  const [token, setToken] = useState('')
  const [newPassword, setNewPassword] = useState('')
  const [step, setStep] = useState<'request' | 'confirm' | 'done'>('request')
  const [msg, setMsg] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  const handleReq = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    try {
      const res = await requestPasswordReset(email)
      setMsg(res.message + (res.dev_reset_token ? ` (dev token: ${res.dev_reset_token})` : ''))
      setStep('confirm')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Request failed')
    }
  }

  const handleConfirm = async (e: FormEvent) => {
    e.preventDefault()
    setError(null)
    try {
      await confirmPasswordReset(token, newPassword)
      setStep('done')
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Reset failed')
    }
  }

  return (
    <div className="flex min-h-screen items-center justify-center bg-slate-50 p-4 dark:bg-[#0B1220]">
      <div className="w-full max-w-md rounded-2xl border border-slate-200 bg-white p-6 shadow-lg dark:border-slate-800 dark:bg-[#101828]">
        <h1 className="text-base font-semibold">Reset Password</h1>
        {error && <div className="my-3"><ErrorBanner title="Error" message={error} /></div>}
        {msg && <p className="my-3 rounded-lg bg-slate-100 p-2.5 text-xs dark:bg-slate-800">{msg}</p>}

        {step === 'request' && (
          <form onSubmit={handleReq} className="mt-4 space-y-4">
            <input
              type="email"
              required
              value={email}
              onChange={(e) => setEmail(e.target.value)}
              placeholder="you@org.com"
              className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
            />
            <button type="submit" className="w-full rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white">
              Request Reset Token
            </button>
          </form>
        )}

        {step === 'confirm' && (
          <form onSubmit={handleConfirm} className="mt-4 space-y-4">
            <input
              type="text"
              required
              value={token}
              onChange={(e) => setToken(e.target.value)}
              placeholder="Reset token"
              className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 font-mono text-xs dark:border-slate-700 dark:bg-slate-900"
            />
            <input
              type="password"
              required
              minLength={10}
              value={newPassword}
              onChange={(e) => setNewPassword(e.target.value)}
              placeholder="New strong password"
              className="w-full rounded-lg border border-slate-300 bg-white px-3 py-2 text-xs dark:border-slate-700 dark:bg-slate-900"
            />
            <button type="submit" className="w-full rounded-lg bg-[#3978F6] px-4 py-2 text-xs font-medium text-white">
              Confirm Password Reset
            </button>
          </form>
        )}

        {step === 'done' && (
          <p className="mt-4 text-xs text-emerald-500">Password reset complete. You may now sign in.</p>
        )}

        <div className="mt-5 border-t border-slate-200 pt-4 text-center text-xs dark:border-slate-800">
          <Link to="/login" className="text-[#3978F6] hover:underline dark:text-[#22D3EE]">
            Back to Sign In
          </Link>
        </div>
      </div>
    </div>
  )
}
