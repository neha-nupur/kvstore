package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"kvstore/internal/controlplane/rbac"
	"kvstore/internal/controlplane/repository"
)

const (
	SCIMSchemaUser  = "urn:ietf:params:scim:schemas:core:2.0:User"
	SCIMSchemaGroup = "urn:ietf:params:scim:schemas:core:2.0:Group"
	SCIMSchemaList  = "urn:ietf:params:scim:api:messages:2.0:ListResponse"
	SCIMSchemaPatch = "urn:ietf:params:scim:api:messages:2.0:PatchOp"
)

// SCIMUserResource matches RFC 7643 Core User representation.
type SCIMUserResource struct {
	Schemas     []string        `json:"schemas"`
	ID          string          `json:"id,omitempty"`
	ExternalID  string          `json:"externalId,omitempty"`
	UserName    string          `json:"userName"`
	DisplayName string          `json:"displayName,omitempty"`
	Active      bool            `json:"active"`
	Emails      []SCIMMultiVal  `json:"emails,omitempty"`
	Groups      []SCIMMultiVal  `json:"groups,omitempty"`
	Meta        map[string]any  `json:"meta,omitempty"`
}

// SCIMGroupResource matches RFC 7643 Core Group representation.
type SCIMGroupResource struct {
	Schemas     []string       `json:"schemas"`
	ID          string         `json:"id,omitempty"`
	ExternalID  string         `json:"externalId,omitempty"`
	DisplayName string         `json:"displayName"`
	Members     []SCIMMultiVal `json:"members,omitempty"`
	Meta        map[string]any `json:"meta,omitempty"`
}

type SCIMMultiVal struct {
	Value   string `json:"value"`
	Display string `json:"display,omitempty"`
	Primary bool   `json:"primary,omitempty"`
	Type    string `json:"type,omitempty"`
}

// CreateOrUpdateSCIMUser creates or updates an org-scoped user idempotently via SCIM 2.0.
func (s *Service) CreateOrUpdateSCIMUser(ctx context.Context, tok repository.SCIMToken, res SCIMUserResource) (SCIMUserResource, error) {
	email := strings.ToLower(strings.TrimSpace(res.UserName))
	for _, em := range res.Emails {
		if em.Primary && strings.Contains(em.Value, "@") {
			email = strings.ToLower(strings.TrimSpace(em.Value))
			break
		}
	}
	if email == "" || !strings.Contains(email, "@") {
		return SCIMUserResource{}, fmt.Errorf("%w: SCIM userName or primary email must be a valid email", repository.ErrValidation)
	}
	extID := strings.TrimSpace(res.ExternalID)
	if extID == "" {
		extID = email
	}
	display := strings.TrimSpace(res.DisplayName)
	if display == "" {
		display = strings.Split(email, "@")[0]
	}

	var usr repository.AuthUser
	existing, gErr := s.repo.GetSCIMIdentityByExternalOrName(ctx, tok.OrgID, extID, email)
	if gErr == nil {
		usr, err := s.sec.GetUserByID(ctx, existing.UserID)
		if err != nil {
			return SCIMUserResource{}, err
		}
		if display != "" && display != usr.Name {
			usr, _ = s.sec.UpdateUserProfile(ctx, usr.ID, display)
		}
		_ = s.repo.SetUserStatusInOrg(ctx, tok.OrgID, usr.ID, res.Active)
		emailsB, _ := json.Marshal(res.Emails)
		groupsB, _ := json.Marshal(res.Groups)
		saved, err := s.repo.UpsertSCIMIdentity(ctx, repository.SCIMIdentity{
			ID:          existing.ID,
			OrgID:       tok.OrgID,
			UserID:      usr.ID,
			ExternalID:  extID,
			UserName:    email,
			DisplayName: display,
			Active:      res.Active,
			EmailsJSON:  string(emailsB),
			GroupsJSON:  string(groupsB),
			MetaJSON:    "{}",
		})
		if err != nil {
			return SCIMUserResource{}, err
		}
		return ToSCIMUserResource(saved), nil
	}

	// Provision new identity in org (only when account linking/auto-provision safe).
	defaultRole := tok.DefaultRole
	if !rbac.IsValidRole(defaultRole) || defaultRole == rbac.RoleOrgOwner || defaultRole == rbac.RoleSecurityAdmin {
		defaultRole = rbac.RoleReadOnly
	}
	var err error
	usr, _, err = s.repo.ProvisionOrLinkSSOUser(ctx, tok.OrgID, email, display, defaultRole, false, true)
	if err != nil {
		if errors.Is(err, repository.ErrConflict) {
			// SCIM provisioning for already-existing email user in same tenant: look up existing membership safely.
			usr, err = s.sec.GetUserByEmail(ctx, email)
			if err != nil {
				return SCIMUserResource{}, err
			}
			if _, mErr := s.sec.GetOrgMembership(ctx, tok.OrgID, usr.ID); mErr != nil {
				_, _ = s.sec.UpsertOrgMembership(ctx, tok.OrgID, usr.ID, defaultRole)
			}
		} else {
			return SCIMUserResource{}, err
		}
	}
	_ = s.repo.SetUserStatusInOrg(ctx, tok.OrgID, usr.ID, res.Active)
	emailsB, _ := json.Marshal(res.Emails)
	groupsB, _ := json.Marshal(res.Groups)
	saved, err := s.repo.UpsertSCIMIdentity(ctx, repository.SCIMIdentity{
		OrgID:       tok.OrgID,
		UserID:      usr.ID,
		ExternalID:  extID,
		UserName:    email,
		DisplayName: display,
		Active:      res.Active,
		EmailsJSON:  string(emailsB),
		GroupsJSON:  string(groupsB),
		MetaJSON:    "{}",
	})
	if err != nil {
		return SCIMUserResource{}, err
	}
	return ToSCIMUserResource(saved), nil
}

// PatchSCIMUser handles standard SCIM PatchOp (active=false deactivation, active=true reactivation, name updates).
func (s *Service) PatchSCIMUser(ctx context.Context, tok repository.SCIMToken, id string, ops []map[string]any) (SCIMUserResource, error) {
	ident, err := s.repo.GetSCIMIdentity(ctx, tok.OrgID, id)
	if err != nil {
		return SCIMUserResource{}, err
	}
	for _, op := range ops {
		path := strings.ToLower(strings.TrimSpace(fmt.Sprint(op["path"])))
		val := op["value"]
		switch {
		case path == "active":
			if b, ok := val.(bool); ok {
				ident.Active = b
			}
		case path == "displayname":
			if str, ok := val.(string); ok && strings.TrimSpace(str) != "" {
				ident.DisplayName = strings.TrimSpace(str)
			}
		case path == "" || path == "attributes":
			if m, ok := val.(map[string]any); ok {
				if b, ok := m["active"].(bool); ok {
					ident.Active = b
				}
				if dn, ok := m["displayName"].(string); ok && strings.TrimSpace(dn) != "" {
					ident.DisplayName = strings.TrimSpace(dn)
				}
			}
		}
	}
	_ = s.repo.SetUserStatusInOrg(ctx, tok.OrgID, ident.UserID, ident.Active)
	saved, err := s.repo.UpsertSCIMIdentity(ctx, ident)
	if err != nil {
		return SCIMUserResource{}, err
	}
	return ToSCIMUserResource(saved), nil
}

// UpsertSCIMGroupAndSyncRoles saves a SCIM group and applies its mapped_role to
// active member identities safely (bounded by non-owner privilege limits).
func (s *Service) UpsertSCIMGroupAndSyncRoles(ctx context.Context, tok repository.SCIMToken, res SCIMGroupResource, explicitMappedRole string) (SCIMGroupResource, error) {
	if strings.TrimSpace(res.DisplayName) == "" {
		return SCIMGroupResource{}, fmt.Errorf("%w: displayName required", repository.ErrValidation)
	}
	role := explicitMappedRole
	if role == "" && tok.RoleMappingJSON != "" {
		var m map[string]string
		if json.Unmarshal([]byte(tok.RoleMappingJSON), &m) == nil {
			role = m[res.DisplayName]
		}
	}
	if role != "" && (!rbac.IsValidRole(role) || role == rbac.RoleOrgOwner || role == rbac.RoleSecurityAdmin) {
		return SCIMGroupResource{}, fmt.Errorf("%w: SCIM group mapping cannot grant privileged role %q", repository.ErrForbidden, role)
	}
	memB, _ := json.Marshal(res.Members)
	g, err := s.repo.UpsertSCIMGroup(ctx, repository.SCIMGroup{
		ID:          res.ID,
		OrgID:       tok.OrgID,
		DisplayName: res.DisplayName,
		ExternalID:  res.ExternalID,
		MappedRole:  role,
		MembersJSON: string(memB),
	})
	if err != nil {
		return SCIMGroupResource{}, err
	}
	if role != "" {
		for _, m := range res.Members {
			if scimU, err := s.repo.GetSCIMIdentity(ctx, tok.OrgID, m.Value); err == nil {
				_, _ = s.sec.UpdateMemberRole(ctx, tok.OrgID, scimU.UserID, role)
			}
		}
	}
	return ToSCIMGroupResource(g), nil
}

func ToSCIMUserResource(u repository.SCIMIdentity) SCIMUserResource {
	var emails, groups []SCIMMultiVal
	_ = json.Unmarshal([]byte(u.EmailsJSON), &emails)
	_ = json.Unmarshal([]byte(u.GroupsJSON), &groups)
	return SCIMUserResource{
		Schemas:     []string{SCIMSchemaUser},
		ID:          u.ID,
		ExternalID:  u.ExternalID,
		UserName:    u.UserName,
		DisplayName: u.DisplayName,
		Active:      u.Active,
		Emails:      emails,
		Groups:      groups,
		Meta: map[string]any{
			"resourceType": "User",
			"created":      u.CreatedAt,
			"lastModified": u.UpdatedAt,
		},
	}
}

func ToSCIMGroupResource(g repository.SCIMGroup) SCIMGroupResource {
	var members []SCIMMultiVal
	_ = json.Unmarshal([]byte(g.MembersJSON), &members)
	return SCIMGroupResource{
		Schemas:     []string{SCIMSchemaGroup},
		ID:          g.ID,
		ExternalID:  g.ExternalID,
		DisplayName: g.DisplayName,
		Members:     members,
		Meta: map[string]any{
			"resourceType": "Group",
			"mappedRole":   g.MappedRole,
			"created":      g.CreatedAt,
			"lastModified": g.UpdatedAt,
		},
	}
}

// ParseSCIMFilter extracts simple equality filters supported by SCIM 2.0 (`userName eq "a@b.c"`, `externalId eq "x"`).
func ParseSCIMFilter(filter string) (userName, externalID string) {
	f := strings.TrimSpace(filter)
	if f == "" {
		return "", ""
	}
	low := strings.ToLower(f)
	if strings.HasPrefix(low, "username eq ") {
		return strings.Trim(strings.TrimSpace(f[len("username eq "):]), `"'`), ""
	}
	if strings.HasPrefix(low, "externalid eq ") {
		return "", strings.Trim(strings.TrimSpace(f[len("externalid eq "):]), `"'`)
	}
	return "", ""
}
