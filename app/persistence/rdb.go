package persistence

import (
	"bufio"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/nhanlq/redis-go/app/store"
)

var RDB_DIR string = DEFAULT_RDB_DIR
var RDB_FILENAME string = DEFAULT_RDB_FILENAME

const DEFAULT_RDB_DIR = "/redis-data"
const DEFAULT_RDB_FILENAME = "dump.rdb"

// NOTE: uses a custom line-based RDB format (see redis-data/example.rdb), not the official
// binary format.

// Returns the path to the RDB file based on the configured directory and filename
func RDBFilePath() string {
	return "." + RDB_DIR + "/" + RDB_FILENAME
}

// Loads the key-value pairs from the RDB file at the given path into the store.
func PersistFromRDB(filePath string) {
	lines, err := readFile(filePath)
	if err != nil {
		log.Println("Unable to persist from RDB file into Redis server:", err.Error())
		return
	}
	processRDBKeyValuePairs(lines)
}

// Dumps the current state of the store to an RDB file on disk.
func DumpToRDB() error {
	filePath := RDBFilePath()
	err := os.MkdirAll(filepath.Dir(filePath), 0755)
	if err != nil {
		return err
	}

	rdbBytes := GetRDBBytes()

	file, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = file.Write(rdbBytes)
	if err != nil {
		return err
	}
	return file.Sync()
}

// Returns the bytes to write to an RDB file. Only string keys are persisted.
func GetRDBBytes() []byte {
	data := store.SnapshotStrings()

	blocks := make([]string, 0, len(data))
	for key, kv := range data {
		block := key + "\n" + kv.Value.(string) + "\n"
		if kv.HasExpiration() {
			block += strconv.Itoa(int(kv.Expiration.Unix())) + "\n"
		}
		blocks = append(blocks, block)
	}

	content := strconv.Itoa(len(blocks)) + "\n"
	if len(blocks) > 0 {
		content += "\n" + strings.Join(blocks, "\n")
	}
	return []byte(content)
}

func readFile(filePath string) ([]string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	fileScanner := bufio.NewScanner(file)
	fileScanner.Split(bufio.ScanLines)

	var lines []string
	for fileScanner.Scan() {
		line := fileScanner.Text()
		line = strings.TrimSpace(strings.Split(line, "//")[0])
		lines = append(lines, line)
	}

	return lines, nil
}

func processRDBKeyValuePairs(lines []string) {
	groupedLines := splitOnDelimiter(lines, "")
	if len(groupedLines) == 0 || len(groupedLines[0]) == 0 {
		log.Println("RDB file is empty or malformed")
		return
	}

	numKeyValuePairs, err := strconv.Atoi(groupedLines[0][0])
	if err != nil {
		log.Println("Error reading number of key-value pairs stored in RDB file:", err.Error())
		return
	}

	if numKeyValuePairs != len(groupedLines)-1 {
		log.Println("Number of key-value pairs in RDB file does not match written value")
		return
	}

	for _, lineGroup := range groupedLines[1:] {
		if len(lineGroup) < 2 || len(lineGroup) > 3 {
			log.Println("Invalid key-value pair configuration in RDB file")
			return
		}

		key := lineGroup[0]
		value := lineGroup[1]

		expiresAt := time.Time{}
		if len(lineGroup) == 3 {
			unixExpirationTimestamp, err := strconv.Atoi(lineGroup[2])
			if err != nil {
				log.Println("Invalid expiration timestamp provided in RDB file:", err.Error())
				return
			}

			expiresAt = time.Unix(int64(unixExpirationTimestamp), 0)
		}

		store.Set(key, value, expiresAt)
	}
}

func splitOnDelimiter(lines []string, delimiter string) [][]string {
	var groupedLines [][]string

	currentGroup := []string{}
	for _, line := range lines {
		if line == delimiter {
			groupedLines = append(groupedLines, currentGroup)
			currentGroup = []string{}
		} else {
			currentGroup = append(currentGroup, line)
		}
	}

	if len(currentGroup) > 0 {
		groupedLines = append(groupedLines, currentGroup)
	}

	return groupedLines
}
