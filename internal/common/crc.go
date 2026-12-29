package common

import (
	"fmt"
	"hash/crc32"
)

// CRCMode controls CRC validation behavior when reading pages.
type CRCMode int32

const (
	// CRCAuto, the default, validates CRC when present in page header, passes when absent.
	CRCAuto CRCMode = iota
	// CRCIgnore skips all CRC validation.
	CRCIgnore
	// CRCStrict requires CRC on every page and validates it.
	CRCStrict
)

// ValidatePageCRC checks a page's IEEE CRC-32 over its data slices, hashed in turn without
// concatenating them.
func ValidatePageCRC(hasCRC bool, expectedCRC int32, mode CRCMode, pageData ...[]byte) error {
	return ValidatePageCRCSum(hasCRC, expectedCRC, mode, func() uint32 { return ComputePageCRC(pageData...) })
}

// ValidatePageCRCSum checks a page's CRC against sum, which is called only if mode needs it.
func ValidatePageCRCSum(hasCRC bool, expectedCRC int32, mode CRCMode, sum func() uint32) error {
	if mode == CRCIgnore {
		return nil
	}

	if !hasCRC {
		if mode == CRCStrict {
			return fmt.Errorf("page CRC required but not present")
		}
		return nil
	}

	actual := int32(sum())
	if actual != expectedCRC {
		return fmt.Errorf("page CRC mismatch: expected 0x%08X, got 0x%08X",
			uint32(expectedCRC), uint32(actual))
	}
	return nil
}

// ComputePageCRC computes the IEEE CRC-32 of page data slices, hashed in turn as ValidatePageCRC
// does.
func ComputePageCRC(pageData ...[]byte) uint32 {
	h := crc32.NewIEEE()
	for _, d := range pageData {
		h.Write(d)
	}
	return h.Sum32()
}
