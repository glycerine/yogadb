package yogadb

// bigLen is the length of a test value meant to go to the VLOG: n at the
// default vlogInlineThreshold of 64, and as many bytes over the threshold
// as n is over 64 at any other, so a test written with n = 200 in mind
// still stores 136 bytes more than the largest inline value. Tests give
// their VLOG values a length from bigLen, and their largest inline values
// vlogInlineThreshold, never a number of bytes chosen against 64.
func bigLen(n int) int {
	if n <= 64 {
		panic("bigLen: n must be more than the default vlogInlineThreshold of 64")
	}
	return vlogInlineThreshold - 64 + n
}
