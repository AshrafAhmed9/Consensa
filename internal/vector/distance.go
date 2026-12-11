package vector

import "math"

// L2Squared returns the squared Euclidean distance between a and b. Skips the sqrt since
// it doesn't change ordering and this is the hot path. NaN if the lengths differ.
func L2Squared(a, b []float32) float32 {
	if len(a) != len(b) {
		return float32(math.NaN())
	}
	// Unrolled by 8 to drop most bounds checks.
	n := len(a) &^ 7 // length rounded down to a multiple of 8
	a8, b8 := a[:n], b[:n]
	var sum float32
	for i := 0; i < n; i += 8 {
		sum += sq(a8[i], b8[i]) + sq(a8[i+1], b8[i+1]) + sq(a8[i+2], b8[i+2]) + sq(a8[i+3], b8[i+3]) +
			sq(a8[i+4], b8[i+4]) + sq(a8[i+5], b8[i+5]) + sq(a8[i+6], b8[i+6]) + sq(a8[i+7], b8[i+7])
	}
	for i := n; i < len(a); i++ {
		sum += sq(a[i], b[i])
	}
	return sum
}

func sq(x, y float32) float32 {
	d := x - y
	return d * d
}
