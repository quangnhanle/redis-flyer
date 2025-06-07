package protocol

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Reads one complete RESP command from the reader, returning the parsed arguments and the
// raw bytes consumed.
func ReadCommand(reader *bufio.Reader) ([]string, []byte, error) {
	var raw bytes.Buffer

	line, err := readLine(reader, &raw)
	if err != nil {
		return nil, nil, err
	}
	if len(line) == 0 {
		return []string{}, raw.Bytes(), nil
	}
	if line[:1] != ARRAY {
		return nil, nil, fmt.Errorf("expected RESP array for command, got %q", line)
	}

	numElements, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, nil, fmt.Errorf("invalid RESP array length %q", line[1:])
	}

	command := make([]string, 0, numElements)
	for range numElements {
		element, err := readBulkString(reader, &raw)
		if err != nil {
			return nil, nil, err
		}
		command = append(command, element)
	}

	return command, raw.Bytes(), nil
}

// Reads a single RESP line from the reader, stripping the trailing CRLF.
func ReadLine(reader *bufio.Reader) (string, error) {
	return readLine(reader, nil)
}

// Reads an RDB file transfer of the form $<length>\r\n<bytes> (no trailing CRLF).
func ReadRDBPayload(reader *bufio.Reader) ([]byte, error) {
	line, err := readLine(reader, nil)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[:1] != BULK_STRING {
		return nil, fmt.Errorf("expected RDB bulk payload, got %q", line)
	}

	length, err := strconv.Atoi(line[1:])
	if err != nil || length < 0 {
		return nil, fmt.Errorf("invalid RDB payload length %q", line[1:])
	}

	payload := make([]byte, length)
	_, err = io.ReadFull(reader, payload)
	if err != nil {
		return nil, err
	}

	return payload, nil
}

func readLine(reader *bufio.Reader, raw *bytes.Buffer) (string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return "", err
	}
	if raw != nil {
		raw.WriteString(line)
	}

	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	return line, nil
}

func readBulkString(reader *bufio.Reader, raw *bytes.Buffer) (string, error) {
	line, err := readLine(reader, raw)
	if err != nil {
		return "", err
	}
	if len(line) == 0 || line[:1] != BULK_STRING {
		return "", fmt.Errorf("expected RESP bulk string, got %q", line)
	}

	length, err := strconv.Atoi(line[1:])
	if err != nil || length < 0 {
		return "", fmt.Errorf("invalid RESP bulk string length %q", line[1:])
	}

	payload := make([]byte, length+2)
	_, err = io.ReadFull(reader, payload)
	if err != nil {
		return "", err
	}
	if raw != nil {
		raw.Write(payload)
	}
	if payload[length] != '\r' || payload[length+1] != '\n' {
		return "", fmt.Errorf("RESP bulk string missing trailing CRLF")
	}

	return string(payload[:length]), nil
}
