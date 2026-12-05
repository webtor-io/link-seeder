//go:build race

package services

// The race detector slows the regexp engine some 25 times (128 KiB: 220 ms).
func init() { raceSlowdown = 30 }
