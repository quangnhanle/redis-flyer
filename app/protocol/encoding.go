package protocol

import (
	"fmt"
	"strconv"
)

// Serializes to the RESP Simple String type
func ToSimpleString(s string) string {
	return SIMPLE_STRING + s + "\r\n"
}

// Serializes to the RESP Simple Error type
func ToSimpleError(errorMessage string) string {
	return SIMPLE_ERROR + errorMessage + "\r\n"
}

// Serializes to the RESP Integer type
func ToInteger(num int) string {
	return fmt.Sprintf("%s%d\r\n", INTEGER, num)
}

// Serializes to the RESP Bulk String type
func ToBulkString(s string) string {
	return fmt.Sprintf("%s%d\r\n%s\r\n", BULK_STRING, len(s), s)
}

// Serializes to the RESP Null Bulk String type
func ToNullBulkString() string {
	return BULK_STRING + "-1\r\n"
}

// Serializes to the RESP Null Array type
func ToNullArray() string {
	return ARRAY + "-1\r\n"
}

// Serializes the header of a RESP Array with the given number of elements.
func ArrayHeader(numElements int) string {
	return ARRAY + strconv.Itoa(numElements) + "\r\n"
}

// Serializes to the RESP Array type, with all elements as bulk strings
func ToArray(a []string) string {
	arrayString := ArrayHeader(len(a))
	for _, s := range a {
		arrayString += ToBulkString(s)
	}
	return arrayString
}

// Serializes to the RESP Array type with mixed content (strings and integers)
func ToMixedArray(items []interface{}) string {
	arrayString := ArrayHeader(len(items))
	for _, item := range items {
		switch v := item.(type) {
		case string:
			arrayString += ToBulkString(v)
		case int:
			arrayString += ToInteger(v)
		default:
			arrayString += ToBulkString(fmt.Sprintf("%v", v))
		}
	}
	return arrayString
}
