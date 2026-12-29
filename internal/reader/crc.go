package reader

import "github.com/parquet-tools/parquet-go/internal/common"

// CRCMode controls CRC validation behavior when reading pages.
type CRCMode = common.CRCMode

const (
	CRCAuto   = common.CRCAuto
	CRCIgnore = common.CRCIgnore
	CRCStrict = common.CRCStrict
)
