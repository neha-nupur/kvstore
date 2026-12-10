package rbac

import "testing"

func TestAllNineSystemRolesAndPermissions(t *testing.T) {
	if len(SystemRoles) != 9 {
		t.Fatalf("expected 9 system roles, got %d", len(SystemRoles))
	}
	for _, r := range SystemRoles {
		if !IsValidRole(r) || len(PermissionsFor(r)) == 0 {
			t.Fatalf("role %q missing permissions", r)
		}
	}
	if HasPermission(RoleReadOnly, PermDataWrite) {
		t.Fatal("read_only must not have data:write")
	}
	if HasPermission(RoleDeveloper, PermSecurityManage) {
		t.Fatal("developer must not have security:manage")
	}
	if !HasPermission(RoleSecurityAdmin, PermAuditRead) {
		t.Fatal("security_admin must have audit:read")
	}
}

func TestPrivilegeEscalationGuards(t *testing.T) {
	if CanAssignRole(RoleOrgAdmin, RoleOrgOwner) {
		t.Fatal("org_admin must not assign org_owner")
	}
	if CanAssignRole(RoleOrgAdmin, RoleSecurityAdmin) {
		t.Fatal("org_admin must not assign security_admin")
	}
	if CanAssignRole(RoleDeveloper, RoleReadOnly) {
		t.Fatal("developer must not assign any role")
	}
	if !CanAssignRole(RoleOrgOwner, RoleOrgOwner) {
		t.Fatal("org_owner must be able to assign org_owner")
	}
	if !CanAssignRole(RoleOrgAdmin, RoleDeveloper) {
		t.Fatal("org_admin should assign developer")
	}
}
