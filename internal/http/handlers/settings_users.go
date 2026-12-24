package handlers

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/auth"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/authn"
	"github.com/open-sspm/open-sspm/internal/http/events"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

type settingsUsersPageOptions struct {
	openAdd    bool
	openEdit   bool
	openDelete bool
	addForm    viewmodels.SettingsUsersForm
	editUserID int64
	editRole   string
	alert      *viewmodels.AlertViewData
}

func (h *Handlers) HandleSettingsUsers(c *echo.Context) error {
	if c.Request().Method != http.MethodGet {
		return c.NoContent(http.StatusMethodNotAllowed)
	}

	open := strings.ToLower(strings.TrimSpace(c.QueryParam("open")))
	id, _ := parseInt64(c.QueryParam("id"))

	opts := settingsUsersPageOptions{
		openAdd:    open == "add",
		openEdit:   open == "edit",
		openDelete: open == "delete",
		editUserID: id,
	}

	return h.renderSettingsUsersPage(c, opts)
}

func (h *Handlers) HandleSettingsUsersNewDialog(c *echo.Context) error {
	if c.Request().Method != http.MethodGet {
		return c.NoContent(http.StatusMethodNotAllowed)
	}
	return h.renderSettingsUsersPage(c, settingsUsersPageOptions{openAdd: true})
}

func (h *Handlers) HandleSettingsUserEditDialog(c *echo.Context) error {
	if c.Request().Method != http.MethodGet {
		return c.NoContent(http.StatusMethodNotAllowed)
	}
	userID, ok := parseInt64(c.Param("id"))
	if !ok || userID <= 0 {
		return h.RenderPageNotFound(c)
	}
	return h.renderSettingsUsersPage(c, settingsUsersPageOptions{openEdit: true, editUserID: userID})
}

func (h *Handlers) HandleSettingsUserDeleteDialog(c *echo.Context) error {
	if c.Request().Method != http.MethodGet {
		return c.NoContent(http.StatusMethodNotAllowed)
	}
	userID, ok := parseInt64(c.Param("id"))
	if !ok || userID <= 0 {
		return h.RenderPageNotFound(c)
	}
	return h.renderSettingsUsersPage(c, settingsUsersPageOptions{openDelete: true, editUserID: userID})
}

func (h *Handlers) HandleSettingsUsersCreate(c *echo.Context) error {
	if c.Request().Method != http.MethodPost {
		return c.NoContent(http.StatusMethodNotAllowed)
	}

	email := auth.NormalizeEmail(c.FormValue("email"))
	role := strings.ToLower(strings.TrimSpace(c.FormValue("role")))
	password := c.FormValue("password")
	confirm := c.FormValue("confirm_password")

	form := viewmodels.SettingsUsersForm{
		Email: email,
		Role:  role,
	}

	if form.Email == "" {
		return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
			openAdd: true,
			addForm: form,
			alert:   destructiveAlert("Email required", "Provide an email address for the team member."),
		})
	}

	if !auth.IsValidEmail(form.Email) {
		return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
			openAdd: true,
			addForm: form,
			alert:   destructiveAlert("Invalid email", "Provide a valid email address (e.g. name@example.com)."),
		})
	}

	switch form.Role {
	case auth.RoleAdmin, auth.RoleViewer:
	default:
		return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
			openAdd: true,
			addForm: form,
			alert:   destructiveAlert("Invalid role", "Role must be admin or viewer."),
		})
	}

	if strings.TrimSpace(password) == "" {
		return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
			openAdd: true,
			addForm: form,
			alert:   destructiveAlert("Password required", "Provide a password for the team member."),
		})
	}

	password = strings.TrimSpace(password)
	confirm = strings.TrimSpace(confirm)

	if password != confirm {
		return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
			openAdd: true,
			addForm: form,
			alert:   destructiveAlert("Passwords do not match", "Confirm the password to continue."),
		})
	}

	if len(password) < 8 {
		return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
			openAdd: true,
			addForm: form,
			alert:   destructiveAlert("Password too short", "Use at least 8 characters."),
		})
	}
	if len(password) > 128 {
		return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
			openAdd: true,
			addForm: form,
			alert:   destructiveAlert("Password too long", "Use at most 128 characters."),
		})
	}

	hash, err := auth.HashPassword(password)
	if err != nil {
		return h.RenderError(c, err)
	}

	_, err = h.Q.CreateAuthUser(c.Request().Context(), gen.CreateAuthUserParams{
		Email:        form.Email,
		PasswordHash: hash,
		Role:         form.Role,
		IsActive:     true,
	})
	if err != nil {
		if isUniqueViolation(err) {
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openAdd: true,
				addForm: form,
				alert:   destructiveAlert("User already exists", "A user with that email address already exists."),
			})
		}
		return h.RenderError(c, err)
	}

	return h.settingsUsersMutationSuccess(c, viewmodels.ToastViewData{
		Category:    "success",
		Title:       "Team member added",
		Description: form.Email,
	})
}

func (h *Handlers) HandleSettingsUserUpdate(c *echo.Context) error {
	if c.Request().Method != http.MethodPost {
		return c.NoContent(http.StatusMethodNotAllowed)
	}

	userID, ok := parseInt64(c.Param("id"))
	if !ok || userID <= 0 {
		return h.RenderPageNotFound(c)
	}

	principal, ok := authn.PrincipalFromContext(c)
	if !ok {
		return c.NoContent(http.StatusForbidden)
	}

	ctx := c.Request().Context()

	user, err := h.Q.GetAuthUser(ctx, userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return h.RenderPageNotFound(c)
		}
		return h.RenderError(c, err)
	}

	role := strings.ToLower(strings.TrimSpace(c.FormValue("role")))
	password := c.FormValue("password")
	confirm := c.FormValue("confirm_password")

	if role != "" {
		switch role {
		case auth.RoleAdmin, auth.RoleViewer:
		default:
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openEdit:   true,
				editUserID: userID,
				editRole:   role,
				alert: &viewmodels.AlertViewData{
					Title:       "Invalid role",
					Message:     "Role must be admin or viewer.",
					Destructive: true,
				},
			})
		}
	}

	changePassword := strings.TrimSpace(password) != "" || strings.TrimSpace(confirm) != ""
	var passwordHash string
	if changePassword {
		if strings.TrimSpace(password) == "" {
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openEdit:   true,
				editUserID: userID,
				editRole:   role,
				alert: &viewmodels.AlertViewData{
					Title:       "Password required",
					Message:     "Provide a new password or leave both fields blank.",
					Destructive: true,
				},
			})
		}

		password = strings.TrimSpace(password)
		confirm = strings.TrimSpace(confirm)

		if password != confirm {
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openEdit:   true,
				editUserID: userID,
				editRole:   role,
				alert: &viewmodels.AlertViewData{
					Title:       "Passwords do not match",
					Message:     "Confirm the new password to continue.",
					Destructive: true,
				},
			})
		}
		if len(password) < 8 {
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openEdit:   true,
				editUserID: userID,
				editRole:   role,
				alert: &viewmodels.AlertViewData{
					Title:       "Password too short",
					Message:     "Use at least 8 characters.",
					Destructive: true,
				},
			})
		}
		if len(password) > 128 {
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openEdit:   true,
				editUserID: userID,
				editRole:   role,
				alert: &viewmodels.AlertViewData{
					Title:       "Password too long",
					Message:     "Use at most 128 characters.",
					Destructive: true,
				},
			})
		}

		hash, err := auth.HashPassword(password)
		if err != nil {
			return h.RenderError(c, err)
		}
		passwordHash = hash
	}

	changeRole := role != "" && strings.ToLower(strings.TrimSpace(user.Role)) != role
	passwordUpdated := false
	if changeRole {
		if principal.UserID == user.ID {
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openEdit:   true,
				editUserID: userID,
				editRole:   role,
				alert: &viewmodels.AlertViewData{
					Title:       "Role change not allowed",
					Message:     "You cannot change your own role.",
					Destructive: true,
				},
			})
		}

		if h.Pool == nil {
			return h.RenderError(c, errors.New("database pool not configured"))
		}

		tx, err := h.Pool.Begin(ctx)
		if err != nil {
			return h.RenderError(c, err)
		}
		defer tx.Rollback(ctx)

		qtx := h.Q.WithTx(tx)

		currentUser, err := qtx.GetAuthUserForUpdate(ctx, userID)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return h.RenderPageNotFound(c)
			}
			return h.RenderError(c, err)
		}

		adminIDs, err := qtx.ListActiveAuthAdminsForUpdate(ctx)
		if err != nil {
			return h.RenderError(c, err)
		}

		if currentUser.IsActive && strings.ToLower(strings.TrimSpace(currentUser.Role)) == auth.RoleAdmin && len(adminIDs) == 1 && role != auth.RoleAdmin {
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openEdit:   true,
				editUserID: userID,
				editRole:   role,
				alert: &viewmodels.AlertViewData{
					Title:       "Role change not allowed",
					Message:     "You cannot downgrade the last active admin.",
					Destructive: true,
				},
			})
		}

		if err := qtx.UpdateAuthUserRole(ctx, gen.UpdateAuthUserRoleParams{ID: userID, Role: role}); err != nil {
			return h.RenderError(c, err)
		}

		if changePassword {
			if err := qtx.UpdateAuthUserPasswordHash(ctx, gen.UpdateAuthUserPasswordHashParams{ID: userID, PasswordHash: passwordHash}); err != nil {
				return h.RenderError(c, err)
			}
			passwordUpdated = true
		}

		if err := tx.Commit(ctx); err != nil {
			return h.RenderError(c, err)
		}
		authn.InvalidateUser(userID)
	}

	if changePassword && !passwordUpdated {
		if err := h.Q.UpdateAuthUserPasswordHash(ctx, gen.UpdateAuthUserPasswordHashParams{ID: userID, PasswordHash: passwordHash}); err != nil {
			return h.RenderError(c, err)
		}
		authn.InvalidateUser(userID)
	}

	if !changeRole && !changePassword {
		return h.settingsUsersMutationSuccess(c, viewmodels.ToastViewData{
			Category: "info",
			Title:    "No changes",
		})
	}

	return h.settingsUsersMutationSuccess(c, viewmodels.ToastViewData{
		Category:    "success",
		Title:       settingsUserUpdateSuccessTitle(changeRole, changePassword),
		Description: strings.TrimSpace(user.Email),
	})
}

func settingsUserUpdateSuccessTitle(changeRole, changePassword bool) string {
	switch {
	case changeRole && changePassword:
		return "Team member updated"
	case changePassword:
		return "Password updated"
	case changeRole:
		return "Role updated"
	default:
		return "Team member updated"
	}
}

func (h *Handlers) HandleSettingsUserDelete(c *echo.Context) error {
	if c.Request().Method != http.MethodPost {
		return c.NoContent(http.StatusMethodNotAllowed)
	}

	userID, ok := parseInt64(c.Param("id"))
	if !ok || userID <= 0 {
		return h.RenderPageNotFound(c)
	}

	principal, ok := authn.PrincipalFromContext(c)
	if !ok {
		return c.NoContent(http.StatusForbidden)
	}

	ctx := c.Request().Context()

	user, err := h.Q.GetAuthUser(ctx, userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return h.RenderPageNotFound(c)
		}
		return h.RenderError(c, err)
	}

	if principal.UserID == user.ID {
		toast := viewmodels.ToastViewData{
			Category:    "error",
			Title:       "Delete not allowed",
			Description: "You cannot delete your own account.",
		}
		if isHX(c) {
			setResponseToast(c, toast)
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openDelete: true,
				editUserID: userID,
				alert:      destructiveAlert(toast.Title, toast.Description),
			})
		}
		return redirectWithFlash(c, "/settings/users", toast)
	}

	if h.Pool == nil {
		return h.RenderError(c, errors.New("database pool not configured"))
	}

	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		return h.RenderError(c, err)
	}
	defer tx.Rollback(ctx)

	qtx := h.Q.WithTx(tx)

	currentUser, err := qtx.GetAuthUserForUpdate(ctx, userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return h.RenderPageNotFound(c)
		}
		return h.RenderError(c, err)
	}

	adminIDs, err := qtx.ListActiveAuthAdminsForUpdate(ctx)
	if err != nil {
		return h.RenderError(c, err)
	}
	if currentUser.IsActive && strings.ToLower(strings.TrimSpace(currentUser.Role)) == auth.RoleAdmin && len(adminIDs) == 1 {
		toast := viewmodels.ToastViewData{
			Category:    "error",
			Title:       "Delete not allowed",
			Description: "You cannot delete the last active admin.",
		}
		if isHX(c) {
			setResponseToast(c, toast)
			return h.renderSettingsUsersPage(c, settingsUsersPageOptions{
				openDelete: true,
				editUserID: userID,
				alert:      destructiveAlert(toast.Title, toast.Description),
			})
		}
		return redirectWithFlash(c, "/settings/users", toast)
	}

	if err := qtx.DeleteAuthUser(ctx, userID); err != nil {
		return h.RenderError(c, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return h.RenderError(c, err)
	}
	authn.InvalidateUser(userID)

	return h.settingsUsersMutationSuccess(c, viewmodels.ToastViewData{
		Category:    "success",
		Title:       "Account deleted",
		Description: strings.TrimSpace(currentUser.Email),
	})
}

func (h *Handlers) renderSettingsUsersPage(c *echo.Context, opts settingsUsersPageOptions) error {
	addVary(c, "HX-Request", "HX-Target")
	data, err := h.buildSettingsUsersViewData(c.Request().Context(), c, opts)
	if err != nil {
		return h.RenderError(c, err)
	}
	if isHX(c) {
		switch {
		case data.OpenAdd:
			return h.RenderComponent(c, views.SettingsUsersAddDialog(data))
		case data.OpenEdit:
			return h.RenderComponent(c, views.SettingsUsersEditDialog(data))
		case data.OpenDelete:
			return h.RenderComponent(c, views.SettingsUsersDeleteDialog(data))
		case opts.openDelete || opts.openEdit:
			// A stale or forbidden action must never return a submit form.
			c.Response().Header().Set("HX-Retarget", "#settings-users-panel")
			c.Response().Header().Set("HX-Reswap", "outerHTML")
			return h.RenderComponent(c, views.SettingsUsersPanel(data))
		case isHXTarget(c, "settings-users-panel"):
			return h.RenderComponent(c, views.SettingsUsersPanel(data))
		}
	}
	return h.RenderComponent(c, views.SettingsUsersPage(data))
}

func (h *Handlers) settingsUsersMutationSuccess(c *echo.Context, toast viewmodels.ToastViewData) error {
	setResponseToast(c, toast)
	if isHX(c) {
		addHXTrigger(c, events.SettingsUsersChanged, map[string]string{"status": normalizeToastCategory(toast.Category)})
		data, err := h.buildSettingsUsersViewData(c.Request().Context(), c, settingsUsersPageOptions{})
		if err != nil {
			return h.RenderError(c, err)
		}
		return h.RenderComponent(c, views.SettingsUsersPanelOOB(data))
	}
	return c.Redirect(http.StatusSeeOther, "/settings/users")
}

func (h *Handlers) buildSettingsUsersViewData(ctx context.Context, c *echo.Context, opts settingsUsersPageOptions) (viewmodels.SettingsUsersViewData, error) {
	layout, _, err := h.LayoutData(ctx, c, "Team members")
	if err != nil {
		return viewmodels.SettingsUsersViewData{}, err
	}

	principal, _ := authn.PrincipalFromContext(c)

	adminCount, err := h.Q.CountAuthAdmins(ctx)
	if err != nil {
		return viewmodels.SettingsUsersViewData{}, err
	}

	rows, err := h.Q.ListAuthUsers(ctx)
	if err != nil {
		return viewmodels.SettingsUsersViewData{}, err
	}

	now := time.Now()
	users := make([]viewmodels.SettingsUsersUserItem, 0, len(rows))
	for _, row := range rows {
		role := strings.ToLower(strings.TrimSpace(row.Role))
		isSelf := principal.UserID == row.ID
		isLastAdmin := row.IsActive && role == auth.RoleAdmin && adminCount == 1
		lastLogin := relativeWithTitleDisplay(now, row.LastLoginAt, "Never", "Never logged in")

		users = append(users, viewmodels.SettingsUsersUserItem{
			ID:        row.ID,
			Email:     strings.TrimSpace(row.Email),
			Role:      role,
			IsActive:  row.IsActive,
			LastLogin: lastLogin,
			CanDelete: !isSelf && !isLastAdmin,
		})
	}

	opts.addForm.Email = strings.TrimSpace(opts.addForm.Email)
	opts.addForm.Role = strings.ToLower(strings.TrimSpace(opts.addForm.Role))
	if opts.addForm.Role == "" {
		opts.addForm.Role = auth.RoleViewer
	}

	data := viewmodels.SettingsUsersViewData{
		Layout:     layout,
		Users:      users,
		HasUsers:   len(users) > 0,
		OpenAdd:    opts.openAdd,
		OpenEdit:   false,
		OpenDelete: false,
		Form:       opts.addForm,
		Alert:      opts.alert,
	}

	if opts.openEdit {
		if opts.editUserID <= 0 {
			if data.Alert == nil {
				data.Alert = &viewmodels.AlertViewData{
					Title:       "Invalid team member",
					Message:     "Select a team member to edit.",
					Destructive: true,
				}
			}
		} else if user, err := h.Q.GetAuthUser(ctx, opts.editUserID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				if data.Alert == nil {
					data.Alert = &viewmodels.AlertViewData{
						Title:       "Team member not found",
						Message:     "That account no longer exists.",
						Destructive: true,
					}
				}
			} else {
				return viewmodels.SettingsUsersViewData{}, err
			}
		} else {
			role := strings.ToLower(strings.TrimSpace(user.Role))
			if opts.editRole != "" {
				role = strings.ToLower(strings.TrimSpace(opts.editRole))
			}

			roleDisabled := false
			roleDisabledReason := ""
			if principal.UserID == user.ID {
				roleDisabled = true
				roleDisabledReason = "You cannot change your own role."
			} else if user.IsActive && strings.ToLower(strings.TrimSpace(user.Role)) == auth.RoleAdmin && adminCount == 1 {
				roleDisabled = true
				roleDisabledReason = "You cannot change the role for the last active admin."
			}

			if roleDisabled {
				role = strings.ToLower(strings.TrimSpace(user.Role))
			}
			data.EditForm = viewmodels.SettingsUsersEditForm{
				ID:                 user.ID,
				Email:              strings.TrimSpace(user.Email),
				Role:               role,
				RoleDisabled:       roleDisabled,
				RoleDisabledReason: roleDisabledReason,
			}
			data.OpenEdit = true
		}
	}

	if opts.openDelete {
		userID := opts.editUserID
		if userID <= 0 {
			if data.Alert == nil {
				data.Alert = &viewmodels.AlertViewData{
					Title:       "Invalid team member",
					Message:     "Select a team member to delete.",
					Destructive: true,
				}
			}
		} else if user, err := h.Q.GetAuthUser(ctx, userID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				if data.Alert == nil {
					data.Alert = &viewmodels.AlertViewData{
						Title:       "Team member not found",
						Message:     "That account no longer exists.",
						Destructive: true,
					}
				}
			} else {
				return viewmodels.SettingsUsersViewData{}, err
			}
		} else {
			if principal.UserID == user.ID {
				if data.Alert == nil {
					data.Alert = &viewmodels.AlertViewData{
						Title:       "Delete not allowed",
						Message:     "You cannot delete your own account.",
						Destructive: true,
					}
				}
			} else if user.IsActive && strings.ToLower(strings.TrimSpace(user.Role)) == auth.RoleAdmin && adminCount == 1 {
				if data.Alert == nil {
					data.Alert = &viewmodels.AlertViewData{
						Title:       "Delete not allowed",
						Message:     "You cannot delete the last active admin.",
						Destructive: true,
					}
				}
			} else {
				data.Delete = viewmodels.SettingsUsersDeleteViewData{
					ID:    user.ID,
					Email: strings.TrimSpace(user.Email),
				}
				data.OpenDelete = true
			}
		}
	}

	return data, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func parseInt64(raw string) (int64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}
