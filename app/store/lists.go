package store

// Represents a Redis list, an ordered collection of string values.
type List struct {
	Entries []string
}

// Channels waiting for an element to be pushed onto a list to fulfill a BLPOP. Guarded
// by the REDIS_STORE mutex.
var blpopWaiters = make(map[string][]chan string)

func registerBlpopWaiterUnlocked(listKeys []string, waitChan chan string) {
	for _, listKey := range listKeys {
		blpopWaiters[listKey] = append(blpopWaiters[listKey], waitChan)
	}
}

// Notifies the first waiter on the given list, using non-blocking sends.
func notifyBlpopWaiterUnlocked(listKey string) {
	for _, waiter := range blpopWaiters[listKey] {
		select {
		case waiter <- listKey:
			return
		default:
		}
	}
}

func removeBlpopWaiterUnlocked(listKeys []string, waitChan chan string) {
	for _, listKey := range listKeys {
		waiters, ok := blpopWaiters[listKey]
		if !ok {
			continue
		}

		newWaiters := make([]chan string, 0, len(waiters))
		for _, waiter := range waiters {
			if waiter != waitChan {
				newWaiters = append(newWaiters, waiter)
			}
		}

		if len(newWaiters) == 0 {
			delete(blpopWaiters, listKey)
		} else {
			blpopWaiters[listKey] = newWaiters
		}
	}
}

func cleanUpBlpopWaiter(listKeys []string, waitChan chan string) {
	REDIS_STORE.mu.Lock()
	defer REDIS_STORE.mu.Unlock()

	removeBlpopWaiterUnlocked(listKeys, waitChan)
}

func reverseSlice(s []string) []string {
	result := make([]string, len(s))
	for i, j := 0, len(s)-1; i <= j; i, j = i+1, j-1 {
		result[i], result[j] = s[j], s[i]
	}
	return result
}

func createEmptyListUnlocked(listKey string, kvs *KeyValueStore) *List {
	list := &List{Entries: []string{}}
	kvs.data[listKey] = KeyValue{Value: list, Type: "list"}
	return list
}

func (list *List) appendElements(elements []string) int {
	list.Entries = append(list.Entries, elements...)
	return len(list.Entries)
}

func (list *List) prependElements(elements []string) int {
	list.Entries = append(elements, list.Entries...)
	return len(list.Entries)
}

func (list *List) getElementsInRange(startIndex int, stopIndex int) []string {
	length := len(list.Entries)

	startIndex, stopIndex = convertRangeIndexes(startIndex, stopIndex, length)
	if stopIndex >= length {
		stopIndex = length - 1
	}
	if startIndex > stopIndex {
		return []string{}
	}

	return list.Entries[startIndex : stopIndex+1]
}

func (list *List) popLeftElements(popCount int) []string {
	length := len(list.Entries)
	if popCount >= length {
		poppedElements := list.Entries
		list.Entries = []string{}
		return poppedElements
	}

	poppedElements := list.Entries[:popCount]
	list.Entries = list.Entries[popCount:]
	return poppedElements
}
