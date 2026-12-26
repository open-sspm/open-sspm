package handlers

import (
	"bytes"
	"errors"
	"net/http"

	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/auth"
	"github.com/open-sspm/open-sspm/internal/http/authn"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

func renderPlainForbidden(c *echo.Context) error {
	c.Response().Header().Set(echo.HeaderContentType, echo.MIMETextPlainCharsetUTF8)
	return c.String(http.StatusForbidden, http.StatusText(http.StatusForbidden))
}

func (h *Handlers) RenderForbidden(c *echo.Context) error {
	if c == nil {
		return errors.New("render forbidden: nil context")
	}
	if c.Request() == nil {
		return renderPlainForbidden(c)
	}
	addVary(c, echo.HeaderAccept, "HX-Request", "HX-Boosted")
	if isHX(c) {
		if !isHXBoosted(c) {
			return renderPlainForbidden(c)
		}
	} else if !wantsHTML(c) {
		return renderPlainForbidden(c)
	}

	layout, _, err := h.LayoutData(c.Request().Context(), c, "Access denied")
	if err != nil {
		return h.RenderError(c, err)
	}

	var body bytes.Buffer
	if err := views.ForbiddenPage(layout, c.Get(authn.ContextKeyRequiredRole) == auth.RoleAdmin).Render(c.Request().Context(), &body); err != nil {
		if IsClientCanceled(c, err) {
			return nil
		}
		return h.RenderError(c, err)
	}

	c.Response().Header().Set(echo.HeaderContentType, echo.MIMETextHTMLCharsetUTF8)
	c.Response().Header().Set(HeaderErrorPage, "1")
	c.Response().WriteHeader(http.StatusForbidden)
	_, err = c.Response().Write(body.Bytes())
	if err != nil && IsClientCanceled(c, err) {
		return nil
	}
	return err
}
