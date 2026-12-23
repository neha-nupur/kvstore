// Package rbac defines the 9 system roles, granular permissions, and
// privilege-escalation guards for KVStore Enterprise.
package rbac

import "slices"

// System role identifiers.
const (
	RoleOrgOwner      = "org_owner"
	RoleOrgAdmin      = "org_admin"
	RoleSecurityAdmin = "security_admin"
	RoleInfraAdmin    = "infra_admin"
	RoleDeveloper     = "developer"
	RoleOperator      = "operator"
	RoleAnalyst       = "analyst"
	RoleBillingAdmin  = "billing_admin"
	RoleReadOnly      = "read_only"
)

// Permission constants.
const (
	PermOrgRead                = "org:read"
	PermOrgUpdate              = "org:update"
	PermOrgDelete              = "org:delete"
	PermOrgBilling             = "org:billing"
	PermProjectRead            = "project:read"
	PermProjectWrite           = "project:write"
	PermEnvRead                = "env:read"
	PermEnvWrite               = "env:write"
	PermTeamRead               = "team:read"
	PermTeamWrite              = "team:write"
	PermMemberRead             = "member:read"
	PermMemberInvite           = "member:invite"
	PermMemberManage           = "member:manage"
	PermClusterRead            = "cluster:read"
	PermClusterWrite           = "cluster:write"
	PermClusterArchive         = "cluster:archive"
	PermClusterHealthRead      = "cluster:health:read"
	PermClusterHealthRefresh   = "cluster:health:refresh"
	PermClusterQuorumValidate  = "cluster:quorum:validate"
	PermClusterDriftRead       = "cluster:drift:read"
	PermClusterOperationRead   = "cluster:operation:read"
	PermClusterOperationManage = "cluster:operation:manage"
	PermClusterScale           = "cluster:scale"
	PermNodeRead               = "node:read"
	PermNodeWrite              = "node:write"
	PermNodeDrain              = "node:drain"
	PermDataPlaneCredRead      = "dataplane:cred:read"
	PermDataPlaneCredManage    = "dataplane:cred:manage"
	PermShardRead              = "shard:read"
	PermShardWrite             = "shard:write"
	PermShardPlan              = "shard:plan"
	PermShardRebalance         = "shard:rebalance"
	PermTopologyRead           = "topology:read"
	PermTopologyManage         = "topology:manage"
	PermDataRead               = "data:read"
	PermDataKeysList           = "data:keys:list"
	PermDataHistoryRead        = "data:history:read"
	PermDataTxnsRead           = "data:transactions:read"
	PermDataMetadataRead       = "data:metadata:read"
	PermDataExport             = "data:export"
	PermDataWrite              = "data:write"
	PermTxnManage              = "txn:manage"
	PermMonitoring             = "monitoring:read"
	PermTelemetryRead          = "telemetry:read"
	PermTelemetryQuery         = "telemetry:query"
	PermTelemetryManage        = "telemetry:manage"
	PermAlertsRead             = "alerts:read"
	PermAlertsManage           = "alerts:manage"
	PermAlertsSilence          = "alerts:silence"
	PermNotificationsManage    = "notifications:manage"
	PermAnalytics               = "analytics:read"
	PermAIAssistant             = "ai:query"
	PermIntelligenceInvestigate = "intelligence:investigate"
	PermAlertManage             = "alert:manage"
	PermBackupManage           = "backup:manage"
	PermBackupRead             = "backup:read"
	PermBackupCreate           = "backup:create"
	PermBackupVerify           = "backup:verify"
	PermBackupPolicyManage     = "backup:policy:manage"
	PermBackupRetentionManage  = "backup:retention:manage"
	PermRestoreRead            = "restore:read"
	PermRestoreValidate        = "restore:validate"
	PermRestoreExecute         = "restore:execute"
	PermAPIKeyRead             = "apikey:read"
	PermAPIKeyManage           = "apikey:manage"
	PermSecurityRead           = "security:read"
	PermSecurityManage         = "security:manage"
	PermAuditRead              = "audit:read"
	PermSSORead                = "sso:read"
	PermSSOManage              = "sso:manage"
	PermSCIMRead               = "scim:read"
	PermSCIMManage             = "scim:manage"
	PermEmailManage            = "email:manage"
	PermKMSRead                = "kms:read"
	PermKMSManage              = "kms:manage"
	PermSIEMRead               = "siem:read"
	PermSIEMManage             = "siem:manage"
	PermComplianceRead         = "compliance:read"
	PermComplianceExport       = "compliance:export"
	PermInfraRead              = "infra:read"
	PermInfraProvision         = "infra:provision"
	PermInfraUpgrade           = "infra:upgrade"
	PermInfraScale             = "infra:scale"
	PermInfraPlacement         = "infra:placement"
	PermInfraDR                = "infra:dr"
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
		PermClusterRead, PermClusterWrite, PermClusterArchive, PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate, PermClusterDriftRead, PermClusterOperationRead, PermClusterOperationManage, PermClusterScale, PermNodeRead, PermNodeWrite, PermNodeDrain, PermShardRead, PermShardWrite, PermShardPlan, PermShardRebalance, PermTopologyRead, PermTopologyManage,
		PermDataRead, PermDataKeysList, PermDataHistoryRead, PermDataTxnsRead, PermDataMetadataRead, PermDataExport, PermDataWrite, PermTxnManage,
		PermMonitoring, PermTelemetryRead, PermTelemetryQuery, PermTelemetryManage, PermAlertsRead, PermAlertsManage, PermAlertsSilence, PermNotificationsManage, PermAnalytics, PermAIAssistant, PermIntelligenceInvestigate, PermAlertManage, PermBackupManage,
		PermBackupRead, PermBackupCreate, PermBackupVerify, PermBackupPolicyManage, PermBackupRetentionManage, PermRestoreRead, PermRestoreValidate, PermRestoreExecute,
		PermAPIKeyRead, PermAPIKeyManage, PermSecurityRead, PermSecurityManage, PermAuditRead,
		PermSSORead, PermSSOManage, PermSCIMRead, PermSCIMManage, PermEmailManage,
		PermKMSRead, PermKMSManage, PermSIEMRead, PermSIEMManage, PermComplianceRead, PermComplianceExport,
		PermInfraRead, PermInfraProvision, PermInfraUpgrade, PermInfraScale, PermInfraPlacement, PermInfraDR,
		PermDataPlaneCredRead, PermDataPlaneCredManage,
	},
	RoleOrgAdmin: {
		PermOrgRead, PermOrgUpdate,
		PermProjectRead, PermProjectWrite, PermEnvRead, PermEnvWrite,
		PermTeamRead, PermTeamWrite, PermMemberRead, PermMemberInvite, PermMemberManage,
		PermClusterRead, PermClusterWrite, PermClusterArchive, PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate, PermClusterDriftRead, PermClusterOperationRead, PermClusterOperationManage, PermClusterScale, PermNodeRead, PermNodeWrite, PermNodeDrain, PermShardRead, PermShardWrite, PermShardPlan, PermShardRebalance, PermTopologyRead, PermTopologyManage,
		PermDataRead, PermDataKeysList, PermDataHistoryRead, PermDataTxnsRead, PermDataMetadataRead, PermDataExport, PermDataWrite, PermTxnManage,
		PermMonitoring, PermTelemetryRead, PermTelemetryQuery, PermTelemetryManage, PermAlertsRead, PermAlertsManage, PermAlertsSilence, PermNotificationsManage, PermAnalytics, PermAIAssistant, PermIntelligenceInvestigate, PermAlertManage, PermBackupManage,
		PermBackupRead, PermBackupCreate, PermBackupVerify, PermBackupPolicyManage, PermBackupRetentionManage, PermRestoreRead, PermRestoreValidate, PermRestoreExecute,
		PermAPIKeyRead, PermAPIKeyManage, PermSecurityRead, PermAuditRead,
		PermSSORead, PermSSOManage, PermSCIMRead, PermSCIMManage, PermEmailManage,
		PermKMSRead, PermSIEMRead, PermSIEMManage, PermComplianceRead, PermComplianceExport,
		PermInfraRead, PermInfraProvision, PermInfraUpgrade, PermInfraScale, PermInfraPlacement, PermInfraDR,
		PermDataPlaneCredRead, PermDataPlaneCredManage,
	},
	RoleSecurityAdmin: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermMemberRead, PermMemberInvite, PermMemberManage,
		PermAPIKeyRead, PermAPIKeyManage, PermSecurityRead, PermSecurityManage, PermAuditRead,
		PermSSORead, PermSSOManage, PermSCIMRead, PermSCIMManage, PermEmailManage,
		PermKMSRead, PermKMSManage, PermSIEMRead, PermSIEMManage, PermComplianceRead, PermComplianceExport,
		PermDataPlaneCredRead, PermDataPlaneCredManage,
		PermBackupRead, PermBackupVerify, PermRestoreRead,
		PermMonitoring, PermTelemetryRead, PermAlertsRead,
	},
	RoleInfraAdmin: {
		PermOrgRead, PermProjectRead, PermProjectWrite, PermEnvRead, PermEnvWrite, PermTeamRead,
		PermClusterRead, PermClusterWrite, PermClusterArchive, PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate, PermClusterDriftRead, PermClusterOperationRead, PermClusterOperationManage, PermClusterScale, PermNodeRead, PermNodeWrite, PermNodeDrain, PermShardRead, PermShardWrite, PermShardPlan, PermShardRebalance, PermTopologyRead, PermTopologyManage,
		PermDataPlaneCredRead, PermDataPlaneCredManage,
		PermMonitoring, PermTelemetryRead, PermTelemetryQuery, PermTelemetryManage, PermAlertsRead, PermAlertsManage, PermAlertsSilence, PermNotificationsManage, PermAnalytics, PermAIAssistant, PermIntelligenceInvestigate, PermAlertManage, PermBackupManage,
		PermBackupRead, PermBackupCreate, PermBackupVerify, PermBackupPolicyManage, PermBackupRetentionManage, PermRestoreRead, PermRestoreValidate, PermRestoreExecute,
		PermInfraRead, PermInfraProvision, PermInfraUpgrade, PermInfraScale, PermInfraPlacement, PermInfraDR, PermKMSRead, PermComplianceRead,
	},
	RoleDeveloper: {
		PermOrgRead, PermProjectRead, PermProjectWrite, PermEnvRead, PermEnvWrite, PermTeamRead,
		PermClusterRead, PermNodeRead, PermShardRead, PermTopologyRead,
		PermClusterHealthRead, PermClusterQuorumValidate, PermClusterDriftRead, PermClusterOperationRead,
		PermDataRead, PermDataKeysList, PermDataHistoryRead, PermDataTxnsRead, PermDataMetadataRead, PermDataExport, PermDataWrite, PermTxnManage,
		PermBackupRead,
		PermMonitoring, PermTelemetryRead, PermTelemetryQuery, PermAlertsRead, PermAnalytics, PermAIAssistant, PermAPIKeyRead, PermInfraRead,
	},
	RoleOperator: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermClusterRead, PermNodeRead, PermShardRead, PermShardPlan, PermShardRebalance, PermTopologyRead,
		PermClusterHealthRead, PermClusterHealthRefresh, PermClusterQuorumValidate, PermClusterDriftRead, PermClusterOperationRead, PermClusterOperationManage,
		PermMonitoring, PermTelemetryRead, PermTelemetryQuery, PermTelemetryManage, PermAlertsRead, PermAlertsManage, PermAlertsSilence, PermNotificationsManage, PermAnalytics, PermAIAssistant, PermIntelligenceInvestigate, PermAlertManage, PermBackupManage,
		PermBackupRead, PermBackupCreate, PermBackupVerify, PermRestoreRead, PermRestoreValidate,
		PermInfraRead, PermInfraUpgrade, PermInfraScale, PermInfraPlacement, PermInfraDR,
	},
	RoleAnalyst: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermClusterRead, PermClusterHealthRead, PermClusterQuorumValidate, PermClusterDriftRead, PermClusterOperationRead, PermNodeRead, PermShardRead, PermTopologyRead, PermDataRead, PermDataKeysList, PermDataHistoryRead, PermDataTxnsRead, PermDataMetadataRead, PermDataExport,
		PermBackupRead, PermMonitoring, PermTelemetryRead, PermTelemetryQuery, PermAlertsRead, PermAnalytics, PermAIAssistant, PermIntelligenceInvestigate, PermComplianceRead, PermInfraRead,
	},
	RoleBillingAdmin: {
		PermOrgRead, PermOrgBilling, PermProjectRead, PermTeamRead,
	},
	RoleReadOnly: {
		PermOrgRead, PermProjectRead, PermEnvRead, PermTeamRead,
		PermClusterRead, PermClusterHealthRead, PermClusterQuorumValidate, PermClusterDriftRead, PermClusterOperationRead, PermNodeRead, PermShardRead, PermTopologyRead, PermBackupRead, PermRestoreRead, PermMonitoring, PermTelemetryRead, PermTelemetryQuery, PermAlertsRead, PermAnalytics, PermInfraRead, PermComplianceRead,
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
