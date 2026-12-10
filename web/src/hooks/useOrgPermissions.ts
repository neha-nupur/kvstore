import { useCallback, useEffect, useState } from 'react'
import { listOrgMembers, listRoles } from '../api/auth'
import { useAuth } from '../context/AuthContext'

export function useOrgPermissions(orgId: string) {
  const { user } = useAuth()
  const [permissions, setPermissions] = useState<Set<string>>(new Set())
  const [roleName, setRoleName] = useState<string>('')
  const [loading, setLoading] = useState(false)

  useEffect(() => {
    if (!orgId || !user) {
      setPermissions(new Set())
      setRoleName('')
      return
    }
    const controller = new AbortController()
    let active = true
    setLoading(true)
    Promise.all([listOrgMembers(orgId), listRoles()])
      .then(([membersPage, rolesResp]) => {
        if (!active || controller.signal.aborted) return
        const mine = membersPage.items.find((m) => m.user_id === user.id && m.status === 'active')
        if (!mine) {
          setPermissions(new Set())
          setRoleName('')
          return
        }
        setRoleName(mine.role_name)
        const roleDef = rolesResp.roles.find((r) => r.name === mine.role_name)
        setPermissions(new Set(roleDef?.permissions ?? []))
      })
      .catch(() => {
        if (!active) return
        setPermissions(new Set())
        setRoleName('')
      })
      .finally(() => {
        if (active) setLoading(false)
      })
    return () => {
      active = false
      controller.abort()
    }
  }, [orgId, user])

  const can = useCallback((perm: string) => permissions.has(perm), [permissions])

  return { permissions, roleName, loading, can }
}
