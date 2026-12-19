package raft

import (
	"sort"
)

// commitmentTracker вычисляет индекс фиксации по подтверждениям
// голосующих узлов и сообщает об изменениях через commitCh.
// Доступ к полям и вызовы методов защищает cm.mu.
type commitmentTracker struct {
	// matchIndex содержит пары voterID → последний известный совпадающий
	// индекс журнала. Только узлы-избиратели текущей конфигурации влияют
	// на commitIndex: setMatch/commit для ID вне map — no-op.
	matchIndex map[int]int

	commitIndex int // текущий commitIndex (монотонно возрастает)
	selfID      int // идентификатор лидера
	startIndex  int // индекс последней записи на момент избрания лидера
	commitCh    chan<- int
	term        int // текущий term лидера

	// pendingNotify — признак потерянного уведомления commitCh.
	// Устанавливается при каждом продвижении commitIndex; сбрасывается
	// при успешной non-blocking отправке. Пока флаг взведён, каждый вызов
	// recalculateCommitIndex (включая не продвигающие) повторяет попытку
	// отправки текущего ct.commitIndex.
	pendingNotify bool
}

// newCommitmentTracker создаёт структуру учёта подтверждений для лидера
// selfID в текущем терме. В startIndex лидер передаёт индекс последней
// записи журнала на момент избрания, до добавления LogNoop.
// Состав голосующих задаётся вызовом setConfiguration.
func newCommitmentTracker(selfID, term, startIndex int, commitCh chan<- int) *commitmentTracker {
	return &commitmentTracker{
		matchIndex:  make(map[int]int),
		commitIndex: -1,
		selfID:      selfID,
		startIndex:  startIndex,
		commitCh:    commitCh,
		term:        term,
	}
}

// setConfiguration обновляет состав голосующих и пересчитывает индекс
// фиксации. Для оставшихся узлов сохраняет matchIndex, для новых задаёт −1.
func (ct *commitmentTracker) setConfiguration(voters []int, lookupTerm func(int) int) {
	newMatchIndex := make(map[int]int, len(voters))
	for _, voter := range voters {
		if val, ok := ct.matchIndex[voter]; ok {
			newMatchIndex[voter] = val
		} else {
			newMatchIndex[voter] = -1
		}
	}
	ct.matchIndex = newMatchIndex
	ct.recalculateCommitIndex(lookupTerm)
}

// setMatch обновляет индекс совпадения журнала узла peerID и пересчитывает
// индекс фиксации. Подтверждения от узлов без права голоса и индексы
// меньше уже известного игнорируются.
func (ct *commitmentTracker) setMatch(peerID, index int, lookupTerm func(int) int) {
	if _, ok := ct.matchIndex[peerID]; !ok {
		return
	}
	if index < ct.matchIndex[peerID] {
		return
	}
	ct.matchIndex[peerID] = index
	ct.recalculateCommitIndex(lookupTerm)
}

// commit обновляет индекс совпадения журнала самого лидера и пересчитывает
// индекс фиксации. Если лидер не входит в число голосующих, вызов игнорируется.
func (ct *commitmentTracker) commit(index int, lookupTerm func(int) int) {
	if _, ok := ct.matchIndex[ct.selfID]; !ok {
		return
	}
	ct.matchIndex[ct.selfID] = index
	ct.recalculateCommitIndex(lookupTerm)
}

// getCommitIndex возвращает текущий индекс фиксации.
func (ct *commitmentTracker) getCommitIndex() int {
	return ct.commitIndex
}

// recalculateCommitIndex выбирает наибольший индекс, подтверждённый
// большинством голосующих. В упорядоченном по возрастанию списке из n
// индексов это элемент с позицией n − quorumSize(n), считая от нуля.
// Индекс фиксации увеличивается, только если выбранный индекс не меньше
// startIndex и запись принадлежит текущему терму лидера.
//
// Если канал commitCh занят, при следующем пересчёте с непустым составом
// голосующих метод повторяет попытку отправить актуальный индекс,
// даже если тот не изменился.
func (ct *commitmentTracker) recalculateCommitIndex(lookupTerm func(int) int) {
	if len(ct.matchIndex) == 0 {
		return
	}
	matchVals := make([]int, 0, len(ct.matchIndex))
	for _, idx := range ct.matchIndex {
		matchVals = append(matchVals, idx)
	}
	sort.Ints(matchVals)

	quorum := quorumSize(len(matchVals))
	median := matchVals[len(matchVals)-quorum]
	if median > ct.commitIndex &&
		lookupTerm(median) == ct.term && median >= ct.startIndex {
		ct.commitIndex = median
		ct.pendingNotify = true
	}
	if ct.pendingNotify {
		select {
		case ct.commitCh <- ct.commitIndex:
			ct.pendingNotify = false
		default:
		}
	}
}
