// Package check provides reusable validation that returns ordinary Go errors.
package check

// NonNegative returns invalid when any value is negative.
func NonNegative[T ~int | ~int64](invalid error, values ...T) error {
	for _, value := range values {
		if value < 0 {
			return invalid
		}
	}
	return nil
}

// As checks the type of a dynamically supplied value.
func As[T any](value any, invalid error) (T, error) {
	typed, ok := value.(T)
	if !ok {
		return typed, invalid
	}
	return typed, nil
}
