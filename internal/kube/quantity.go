package kube

import (
	"errors"
	"math"
	"regexp"
	"strconv"
)

var quantityPattern = regexp.MustCompile(
	`^([0-9]{1,30}(?:\.[0-9]{0,30})?|\.[0-9]{1,30})(Ki|Mi|Gi|Ti|Pi|Ei|n|u|m|k|M|G|T|P|E|[eE][+-]?[0-9]{1,2})?$`)

var suffixes = map[string]float64{
	"": 1, "Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40, "Pi": 1 << 50, "Ei": 1 << 60,
	"n": 1e-9, "u": 1e-6, "m": 1e-3, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15, "E": 1e18,
}

var errQuantity = errors.New("invalid Kubernetes quantity")

// ParseQuantity reads a Kubernetes resource quantity such as "512M", "128Mi", "250m" or "1524504n".
// NaN, infinity, signs and anything else are refused.
func ParseQuantity(raw string) (float64, error) {
	if len(raw) > 64 {
		return 0, errQuantity
	}
	match := quantityPattern.FindStringSubmatch(raw)
	if match == nil {
		return 0, errQuantity
	}
	number, err := strconv.ParseFloat(match[1], 64)
	if err != nil {
		return 0, errQuantity
	}
	if factor, ok := suffixes[match[2]]; ok {
		return number * factor, nil
	}
	exponent, err := strconv.Atoi(match[2][1:])
	if err != nil {
		return 0, errQuantity
	}
	return number * math.Pow10(exponent), nil
}
