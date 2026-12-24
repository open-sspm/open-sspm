package handlers

import (
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

const timeDisplayTitleLayout = "Jan 2, 2006 3:04 PM UTC"

func calendarDateDisplay(value pgtype.Timestamptz) viewmodels.TimeDisplay {
	return calendarDateDisplayWithFallback(value, "—")
}

func calendarDateDisplayOrEmpty(value pgtype.Timestamptz) viewmodels.TimeDisplay {
	return calendarDateDisplayWithFallback(value, "")
}

func calendarDateDisplayWithFallback(value pgtype.Timestamptz, fallback string) viewmodels.TimeDisplay {
	if !value.Valid {
		return viewmodels.TimeDisplay{Label: fallback}
	}
	return viewmodels.TimeDisplay{Label: value.Time.UTC().Format("Jan 2, 2006")}
}

func calendarDateWithRelativeDisplay(value pgtype.Timestamptz) viewmodels.TimeDisplay {
	if !value.Valid {
		return viewmodels.TimeDisplay{Label: "—"}
	}
	return viewmodels.TimeDisplay{
		Label:    value.Time.UTC().Format("Jan 2, 2006"),
		Relative: relativeDateLabel(value.Time),
	}
}

func dateDisplay(value pgtype.Date) viewmodels.TimeDisplay {
	if !value.Valid {
		return viewmodels.TimeDisplay{}
	}
	return viewmodels.TimeDisplay{Label: value.Time.UTC().Format("2006-01-02")}
}

func relativeWithTitleDisplay(now time.Time, value pgtype.Timestamptz, emptyLabel, emptyTitle string) viewmodels.TimeDisplay {
	if !value.Valid {
		return viewmodels.TimeDisplay{
			Label: emptyLabel,
			Title: emptyTitle,
		}
	}
	return viewmodels.TimeDisplay{
		Label: formatAge(now, value.Time),
		Title: value.Time.UTC().Format(timeDisplayTitleLayout),
	}
}

func relativeDateLabel(t time.Time) string {
	return relativeDateLabelAt(time.Now().UTC(), t)
}

func relativeDateLabelAt(now, t time.Time) string {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	// These labels sit next to UTC calendar dates. Count day boundaries,
	// so a credential expiring just after midnight is not shown as due today.
	now = now.UTC().Truncate(24 * time.Hour)
	t = t.UTC().Truncate(24 * time.Hour)

	if t.After(now) {
		days := int(t.Sub(now).Hours() / 24)
		switch {
		case days <= 0:
			return "today"
		case days == 1:
			return "in 1d"
		case days < 365:
			return "in " + strconv.Itoa(days) + "d"
		default:
			return "in " + strconv.Itoa(days/365) + "y"
		}
	}

	days := int(now.Sub(t).Hours() / 24)
	switch {
	case days <= 0:
		return "today"
	case days == 1:
		return "1d ago"
	case days < 365:
		return strconv.Itoa(days) + "d ago"
	default:
		return strconv.Itoa(days/365) + "y ago"
	}
}
