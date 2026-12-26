package types

import (
	"fmt"
	"time"
)

// ParseDateString parses a date string in format "2006-01-02" and returns days since Unix epoch.
func ParseDateString(s string) (int32, error) {
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return 0, fmt.Errorf("parse date %q: %w", s, err)
	}
	// Unix seconds avoid time.Duration, which saturates outside 1677-2262; midnight UTC divides exactly.
	return int32(t.Unix() / secondsPerDay), nil
}

const (
	// Years outside 0000-9999 do not round-trip through "2006-01-02" / time.Parse.
	minISO8601DateDays = -719528 // 0000-01-01
	maxISO8601DateDays = 2932896 // 9999-12-31
)

// ConvertDateLogicalValue formats an int32 DATE as "2006-01-02", keeping the day count outside years 0000-9999.
func ConvertDateLogicalValue(val any) any {
	if val == nil {
		return val
	}

	if v, ok := valueInt32(val); ok {
		if v < minISO8601DateDays || v > maxISO8601DateDays {
			return val
		}
		epochDate := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
		resultDate := epochDate.AddDate(0, 0, int(v))
		return resultDate.Format("2006-01-02")
	}

	return val
}
