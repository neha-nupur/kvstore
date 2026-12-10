// Package rbac defines the 9 system roles, granular permissions, and
// privilege-escalation guards for KVStore Enterprise.
package rbac

import "slices"

// System role identifiers.
const (
	RoleOrgOwner     = "org_owner"
	RoleOrgAdmin     = "org_admin"
	RoleSecurityAdmin = "security_admin"
	RoleInfraAdmin   = "infra_admin"
	RoleDeveloper    = "developer"
	RoleOperator     = "operator"
	RoleAnalyst      = "analyst"
	RoleBillingAdmin = "billing_admin"
	RoleReadOnly     = "read_only"
)

// Permission constants.
const (
	PermOrgRead       = "org:read"
	PermOrgUpdate     = "org:update"
	PermOrgDelete     = "org:delete"
	PermOrgBilling    = "org:billing"
	PermProjectRead   = "project:read"
	PermProjectWrite  = "project:write"
	PermEnvRead       = "env:read"
	PermEnvWrite      = "env:write"
	PermTeamRead      = "team:read"
	PermTeamWrite     = "team:write"
	PermMemberRead    = "member:read"
	PermMemberInvite  = "member:invite"
	PermMemberManage  = "member:manage"
	PermClusterRead           = "cluster:read"
	PermClusterWrite          = "cluster:write"
	PermClusterArchive        = "cluster:archive"
	PermClusterHealthRead     = "cluster:health:read"
	PermClusterHealthRefresh  = "cluster:health:refresh"
	PermClusterQuorumValidate = "cluster:quorum:validate"
	PermNodeRead              = "node:read"
	PermNodeWrite             = "node:write"
	PermShardRead     = "shard:read"
	PermShardWrite    = "shard:write"
	PermDataRead      = "data:read"
	PermDataWrite     = "data:write"
	PermTxnManage     = "txn:manage"
	PermMonitoring    = "monitoring:read"
	PermAnalytics     = "analytics:read"
	PermAIAssistant   = "ai:query"
	PermAlertManage   = "alert:manage"
	PermBackupManage  = "backup:manage"
	PermAPIKeyRead    = "apikey:read"
	PermAPIKeyManage  = "apikey:manage"
	PermSecurityRead  = "security:read"
	PermSecurityManage = "security:manage"
	PermAuditRead     = "audit:read"
)

// SystemRoles lists all 9 predefined roles in display/hierarchy order.
var SystemRoles = []string{
	RoleOrgOwner,
	RoleOrgAdmin,
	RoleSecurityAdmin,
	RoleInfraAdmin,
	RoleDeveloper,
	RoleOperator,
	RoleAnalyst,
	RoleBillingAdmin,
	RoleReadOnly,
}

var rolePermissions = map[string][]string{
	RoleOrgOwner: {
		PermOrgRead, PermOrgUpdate, PermOrgDelete, PermOrgBilling,
		PermProjectRead, PermProjectWrite, PermEnvRead, PermEnvWrite,
		PermTeamRead, PermTeamWrite, PermMemberRead, PermMemberInvite, PermMemberManage,
		PermClusterRead, PermClusterWrite, PermClusterArchive, PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate, PermNodeRead, PermNodeWrite, PermShardRead, PermShardWrite,
		PermDataRead, PermDataWrite, PermTxnManage,
		PermMonitoring, PermAnalytics, PermAIAssistant, PermAlertManage, PermBackupManage,
		PermAPIKeyRead, PermAPIKeyManage, PermSecurityRead, PermSecurityManage, PermAuditRead,
	},
	RoleOrgAdmin: {
		PermOrgRead, PermOrgUpdate,
		PermProjectRead, PermProjectWrite, PermEnvRead, PermEnvWrite,
		PermTeamRead, PermTeamWrite, PermMemberRead, PermMemberInvite, PermMemberManage,
		PermClusterRead, PermClusterWrite, PermClusterArchive, PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate, PermNodeRead, PermNodeWrite, PermShardRead, PermShardWrite,
		PermDataRead, PermDataWrite, PermTxnManage,
		PermMonitoring, PermAnalytics, PermAIAssistant, PermAlertManage, PermBackupManage,
		PermAPIKeyRead, PermAPIKeyManage, PermSecurityRead, PermAuditRead,
	},
	RoleSecurityAdmin: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermMemberRead, PermMemberInvite, PermMemberManage,
		PermAPIKeyRead, PermAPIKeyManage, PermSecurityRead, PermSecurityManage, PermAuditRead,
		PermMonitoring,
	},
	RoleInfraAdmin: {
		PermOrgRead, PermProjectRead, PermProjectWrite, PermEnvRead, PermEnvWrite, PermTeamRead,
		PermClusterRead, PermClusterWrite, PermClusterArchive, PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate, PermNodeRead, PermNodeWrite, PermShardRead, PermShardWrite,
		PermMonitoring, PermAnalytics, PermAIAssistant, PermAlertManage, PermBackupManage,
	},
	RoleDeveloper: {
		PermOrgRead, PermProjectRead, PermProjectWrite, PermEnvRead, PermEnvWrite, PermTeamRead,
		PermClusterRead, PermNodeRead, PermShardRead,
		PermClusterHealthRead, PermClusterQuorumValidate,
		PermDataRead, PermDataWrite, PermTxnManage,
		PermMonitoring, PermAnalytics, PermAIAssistant, PermAPIKeyRead,
	},
	RoleOperator: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermClusterRead, PermNodeRead, PermShardRead,
		PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate,
		PermMonitoring, PermAnalytics, PermAIAssistant, PermAlertManage, PermBackupManage,
	},
	RoleAnalyst: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermClusterRead, PermClusterHealthRead, PermClusterQuorumValidate, PermNodeRead, PermShardRead, PermDataRead,
		PermMonitoring, PermAnalytics, PermAIAssistant,
	},
	RoleBillingAdmin: {
		PermOrgRead, PermOrgBilling, PermProjectRead, PermTeamRead,
	},
	RoleReadOnly: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermClusterRead, PermClusterHealthRead, PermClusterQuorumValidate, PermNodeRead, PermShardRead, PermMonitoring,
	},
}

// IsValidRole reports whether role is one of the 9 system roles.
func IsValidRole(role string) bool {
	_, ok := rolePermissions[role]
	return ok
}

// IsValidPermission reports whether perm is a known system permission.
func IsValidPermission(perm string) bool {
	return slices.Contains(rolePermissions[RoleOrgOwner], perm)
}

// PermissionsFor returns a copy of the permissions granted to role.
func PermissionsFor(role string) []string {
	perms := rolePermissions[role]
	out := make([]string, len(perms))
	copy(out, perms)
	return out
}

// HasPermission checks whether role grants perm.
func HasPermission(role, perm string) bool {
	return slices.Contains(rolePermissions[role], perm)
}

// CanAssignRole enforces privilege-escalation boundaries:
// - Only org_owner may assign or revoke org_owner or security_admin.
// - org_admin and security_admin may assign non-owner, non-security-admin roles.
func CanAssignRole(actorRole, targetRole string) bool {
	if !IsValidRole(targetRole) {
		return false
	}
	if actorRole == RoleOrgOwner {
		return true
	}
	if targetRole == RoleOrgOwner || targetRole == RoleSecurityAdmin {
		return false
	}
	return actorRole == RoleOrgAdmin || actorRole == RoleSecurityAdmin
}
