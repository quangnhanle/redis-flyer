package store

// Represents a Redis sorted set: unique members ordered by an associated float64 score.
type SortedSet struct {
	Scores   map[string]float64
	SkipList *SkipList
}

// Represents a (member, score) pair being added to a sorted set
type MemberScore struct {
	Member string
	Score  float64
}

func createEmptySortedSetUnlocked(setKey string, kvs *KeyValueStore) *SortedSet {
	sortedSet := &SortedSet{Scores: make(map[string]float64), SkipList: NewSkipList()}
	kvs.data[setKey] = KeyValue{Value: sortedSet, Type: "zset"}
	return sortedSet
}

func (sortedSet *SortedSet) addMembers(memberScores []MemberScore) int {
	numNewMembers := 0
	for _, ms := range memberScores {
		currentScore, ok := sortedSet.Scores[ms.Member]
		if !ok {
			numNewMembers += 1
		}

		sortedSet.SkipList.Insert(ms.Score, ms.Member, currentScore, ok)
		sortedSet.Scores[ms.Member] = ms.Score
	}
	return numNewMembers
}

func (sortedSet *SortedSet) removeMembers(members []string) int {
	numRemovedMembers := 0
	for _, member := range members {
		currentScore, ok := sortedSet.Scores[member]
		if !ok {
			continue
		}

		sortedSet.SkipList.Delete(currentScore, member)
		delete(sortedSet.Scores, member)
		numRemovedMembers += 1
	}
	return numRemovedMembers
}

// Returns the rank and score of a member, and whether the member exists.
func (sortedSet *SortedSet) getRankAndScore(member string) (int, float64, bool) {
	score, ok := sortedSet.Scores[member]
	if !ok {
		return 0, 0, false
	}

	return sortedSet.SkipList.GetRank(score, member), score, true
}
