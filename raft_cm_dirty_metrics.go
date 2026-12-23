package raft

import (
	"math"
	"math/bits"
	"slices"
	"time"
)

// dirtyCause обозначает причину начала периода незаписанных изменений
// журнала. Её определяет первая отметка. Порядок значений совпадает
// с порядком групп в отчёте.
type dirtyCause int

const (
	// dirtyCauseLeaderAppend — добавление пакета записей лидером.
	dirtyCauseLeaderAppend dirtyCause = iota
	// dirtyCauseFollowerAppend — добавление или замена суффикса ведомым.
	dirtyCauseFollowerAppend
	// dirtyCauseCompact — уплотнение журнала без добавления записей.
	dirtyCauseCompact
	// dirtyCauseInstallSnapshot — установка снимка без добавления записей.
	dirtyCauseInstallSnapshot
	// dirtyCauseInitial — начальный период нового узла. При восстановлении
	// сохранённого состояния этот период отменяется.
	dirtyCauseInitial
)

// dirtyCauseCount — число возможных причин начала периода.
const dirtyCauseCount = int(dirtyCauseInitial) + 1

// Имена причин начала периода в отчёте PersistV2.
const (
	_dirtyCauseLeaderAppendName    = "leader_append"
	_dirtyCauseFollowerAppendName  = "follower_append"
	_dirtyCauseCompactName         = "compact"
	_dirtyCauseInstallSnapshotName = "install_snapshot"
	_dirtyCauseInitialName         = "initial"
)

// dirtyCauseNames содержит имена причин в порядке их публикации.
// Индекс каждого имени соответствует значению dirtyCause.
var dirtyCauseNames = [dirtyCauseCount]string{
	_dirtyCauseLeaderAppendName,
	_dirtyCauseFollowerAppendName,
	_dirtyCauseCompactName,
	_dirtyCauseInstallSnapshotName,
	_dirtyCauseInitialName,
}

// _dirtyBucketCount — число корзин в каждой гистограмме.
// Нулевая корзина отведена для нуля. Корзина k+1 охватывает значения
// от 2^k до 2^(k+1)−1 включительно для k от 0 до 63.
const _dirtyBucketCount = 65

// dirtyBucket возвращает номер корзины для v. Для нуля это 0,
// для положительного значения — число битов в его двоичной записи.
func dirtyBucket(v uint64) int {
	if v == 0 {
		return 0
	}
	return 64 - bits.LeadingZeros64(v)
}

// dirtyHistogram хранит 65 счётчиков. До переполнения их сумма равна
// числу наблюдений. При переполнении счётчик сохраняет значение
// math.MaxUint64, а метод add возвращает true.
type dirtyHistogram [_dirtyBucketCount]uint64

// add увеличивает счётчик для значения v. Если счётчик уже достиг
// math.MaxUint64, оставляет его без изменений и возвращает true.
func (h *dirtyHistogram) add(v uint64) (overflow bool) {
	idx := dirtyBucket(v)
	if h[idx] == math.MaxUint64 {
		return true
	}
	h[idx]++
	return false
}

// addSaturating складывает неотрицательные счётчики. При переполнении
// возвращает math.MaxInt64 и устанавливает признак overflow.
func addSaturating(a, b int64, overflow *bool) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		*overflow = true
		return math.MaxInt64
	}
	return a + b
}

// dirtyCauseStats хранит число завершённых периодов с одной причиной,
// а также суммы, минимумы и максимумы их длительности, времени ожидания,
// числа отметок и добавленных записей. Границы определены при periods > 0.
type dirtyCauseStats struct {
	periods      int64
	sumAgeNS     int64
	minAgeNS     int64
	maxAgeNS     int64
	sumWaitNS    int64
	minWaitNS    int64
	maxWaitNS    int64
	sumMarks     int64
	minMarks     int64
	maxMarks     int64
	sumAdditions int64
	minAdditions int64
	maxAdditions int64
}

// dirtyMetrics хранит статистику периодов незаписанных изменений журнала.
// Период начинается с первой отметки об изменении и завершается после
// успешного сохранения состояния. При смене роли статистика сохраняется
// в памяти узла. На диск она не записывается.
//
// Нулевое значение готово к использованию. Во время однопоточной
// инициализации блокировка не нужна. При совместном доступе
// статистику защищает cm.mu.
type dirtyMetrics struct {
	// open — признак незавершённого периода; firstMark — первая монотонная
	// отметка, firstCause — её группа, marks — число отметок (первая и
	// повторные), additions — накопленные добавления открытого периода.
	open       bool
	firstMark  time.Time
	firstCause dirtyCause
	marks      int64
	additions  int64

	// causes — итоги завершённых периодов по группам происхождения.
	causes [dirtyCauseCount]dirtyCauseStats

	// Гистограммы завершённых периодов: добавления и возраст всех
	// атрибутированных периодов и отдельно только периода initial.
	// Точное исключение initial выполняется вычитанием корзин.
	additionsAll dirtyHistogram
	agesAll      dirtyHistogram
	initialAdds  dirtyHistogram
	initialAges  dirtyHistogram

	// unattributed — число полных сохранений журнала, у которых не было
	// первой отметки: приспособление выставило флаг напрямую. Возраст
	// такого наблюдения не подменяется нулём, наблюдение не входит
	// ни в группы, ни в гистограммы.
	unattributed int64

	// overflow — признак переполнения суммы или счётчика: ряд непригоден.
	overflow bool
}

// mark отмечает изменение журнала в текущий момент. Повторные отметки
// увеличивают счётчики отметок и добавленных записей, сохраняя время
// и причину начала периода.
// Требует удержания cm.mu, кроме однопоточной инициализации модуля.
func (m *dirtyMetrics) mark(cause dirtyCause, additions int64) {
	m.markAt(cause, additions, time.Now())
}

// markAt отмечает изменение журнала в момент at. В тестах это позволяет
// задавать длительность периода без ожидания.
// Требует удержания cm.mu на тех же условиях, что и mark.
func (m *dirtyMetrics) markAt(cause dirtyCause, additions int64, at time.Time) {
	if !m.open {
		m.open = true
		m.firstMark = at
		m.firstCause = cause
		m.marks = 1
		m.additions = additions
		return
	}
	m.marks = addSaturating(m.marks, 1, &m.overflow)
	m.additions = addSaturating(m.additions, additions, &m.overflow)
}

// cancelInitial отменяет начальный период при восстановлении состояния
// из хранилища. Отменённый период не входит в статистику сохранений.
// Требует удержания cm.mu на тех же условиях, что и mark.
func (m *dirtyMetrics) cancelInitial() {
	if !m.open || m.firstCause != dirtyCauseInitial {
		return
	}
	m.open = false
	m.firstMark = time.Time{}
	m.firstCause = 0
	m.marks = 0
	m.additions = 0
}

// completeAt завершает период незаписанных изменений журнала.
// Время ожидания отсчитывается от первой отметки до начала сохранения
// (start), длительность периода — от первой отметки до конца сохранения (end).
//
// Если открытого периода нет, метод учитывает сохранение в Unattributed
// и оставляет гистограммы без изменений.
// Требует удержания cm.mu.
func (m *dirtyMetrics) completeAt(start, end time.Time) {
	if !m.open {
		m.unattributed = addSaturating(m.unattributed, 1, &m.overflow)
		return
	}
	ageNS := end.Sub(m.firstMark).Nanoseconds()
	waitNS := start.Sub(m.firstMark).Nanoseconds()
	if ageNS < 0 {
		ageNS = 0
	}
	if waitNS < 0 {
		waitNS = 0
	}

	stats := &m.causes[m.firstCause]
	stats.periods = addSaturating(stats.periods, 1, &m.overflow)
	stats.sumAgeNS = addSaturating(stats.sumAgeNS, ageNS, &m.overflow)
	stats.sumWaitNS = addSaturating(stats.sumWaitNS, waitNS, &m.overflow)
	stats.sumMarks = addSaturating(stats.sumMarks, m.marks, &m.overflow)
	stats.sumAdditions = addSaturating(stats.sumAdditions, m.additions, &m.overflow)
	if stats.periods == 1 {
		stats.minAgeNS, stats.maxAgeNS = ageNS, ageNS
		stats.minWaitNS, stats.maxWaitNS = waitNS, waitNS
		stats.minMarks, stats.maxMarks = m.marks, m.marks
		stats.minAdditions, stats.maxAdditions = m.additions, m.additions
	} else {
		stats.minAgeNS = min(stats.minAgeNS, ageNS)
		stats.maxAgeNS = max(stats.maxAgeNS, ageNS)
		stats.minWaitNS = min(stats.minWaitNS, waitNS)
		stats.maxWaitNS = max(stats.maxWaitNS, waitNS)
		stats.minMarks = min(stats.minMarks, m.marks)
		stats.maxMarks = max(stats.maxMarks, m.marks)
		stats.minAdditions = min(stats.minAdditions, m.additions)
		stats.maxAdditions = max(stats.maxAdditions, m.additions)
	}
	if m.additionsAll.add(uint64(m.additions)) {
		m.overflow = true
	}
	if m.agesAll.add(uint64(ageNS)) {
		m.overflow = true
	}
	if m.firstCause == dirtyCauseInitial {
		if m.initialAdds.add(uint64(m.additions)) {
			m.overflow = true
		}
		if m.initialAges.add(uint64(ageNS)) {
			m.overflow = true
		}
	}

	m.open = false
	m.firstMark = time.Time{}
	m.firstCause = 0
	m.marks = 0
	m.additions = 0
}

// dirtyActiveSnapshot хранит данные незавершённого периода на момент
// подготовки отчёта. Этот период учитывается отдельно от завершённых.
type dirtyActiveSnapshot struct {
	present   bool
	cause     dirtyCause
	marks     int64
	additions int64
	age       time.Duration
}

// dirtySnapshot хранит согласованную копию статистики для одного отчёта.
// Массивы счётчиков копируются целиком и не зависят от дальнейших
// изменений в модуле.
type dirtySnapshot struct {
	causes       [dirtyCauseCount]dirtyCauseStats
	active       dirtyActiveSnapshot
	additionsAll dirtyHistogram
	agesAll      dirtyHistogram
	initialAdds  dirtyHistogram
	initialAges  dirtyHistogram
	unattributed int64
	overflow     bool
}

// snapshot копирует статистику и вычисляет длительность открытого
// периода от первой отметки до now. Период остаётся открытым
// и не входит в гистограммы завершённых периодов.
// Требует удержания cm.mu.
func (m *dirtyMetrics) snapshot(now time.Time) dirtySnapshot {
	snap := dirtySnapshot{
		causes:       m.causes,
		additionsAll: m.additionsAll,
		agesAll:      m.agesAll,
		initialAdds:  m.initialAdds,
		initialAges:  m.initialAges,
		unattributed: m.unattributed,
		overflow:     m.overflow,
	}
	if m.open {
		age := now.Sub(m.firstMark)
		if age < 0 {
			age = 0
		}
		snap.active = dirtyActiveSnapshot{
			present:   true,
			cause:     m.firstCause,
			marks:     m.marks,
			additions: m.additions,
			age:       age,
		}
	}
	return snap
}

// statsDirtyCauseV1 описывает завершённые периоды с одной причиной
// в отчёте PersistV2. Для длительности, времени ожидания, числа отметок
// и добавленных записей приводятся сумма, минимум и максимум.
// Время указано в наносекундах. Если завершённых периодов нет,
// минимумы и максимумы равны null. RepeatedMarks учитывает все отметки,
// кроме первой в каждом периоде.
type statsDirtyCauseV1 struct {
	Cause         string `json:"Cause"`
	Periods       int64  `json:"Periods"`
	SumMarks      int64  `json:"SumMarks"`
	RepeatedMarks int64  `json:"RepeatedMarks"`
	SumAdditions  int64  `json:"SumAdditions"`
	MinAdditions  *int64 `json:"MinAdditions"`
	MaxAdditions  *int64 `json:"MaxAdditions"`
	MinMarks      *int64 `json:"MinMarks"`
	MaxMarks      *int64 `json:"MaxMarks"`
	SumAgeNs      int64  `json:"SumAgeNs"`
	MinAgeNs      *int64 `json:"MinAgeNs"`
	MaxAgeNs      *int64 `json:"MaxAgeNs"`
	SumWaitNs     int64  `json:"SumWaitNs"`
	MinWaitNs     *int64 `json:"MinWaitNs"`
	MaxWaitNs     *int64 `json:"MaxWaitNs"`
}

// statsDirtyActiveV1 описывает открытый период на момент подготовки
// отчёта. Cause указывает причину первой отметки, Marks — число всех
// отметок, RepeatedMarks — число повторных, Additions — число добавленных
// записей, AgeNs — время с первой отметки в наносекундах.
type statsDirtyActiveV1 struct {
	Cause         string `json:"Cause"`
	Marks         int64  `json:"Marks"`
	RepeatedMarks int64  `json:"RepeatedMarks"`
	Additions     int64  `json:"Additions"`
	AgeNs         int64  `json:"AgeNs"`
}

// statsDirtyV1 описывает раздел DirtyPeriods отчёта PersistV2.
// Causes содержит итоги по пяти причинам начала периода в порядке
// dirtyCauseNames. В Active указан открытый период или null, если его нет.
//
// Четыре гистограммы по 65 корзин отражают число добавленных записей
// и длительность периодов в наносекундах. AdditionsBuckets и AgeBuckets
// охватывают все завершённые периоды с известной причиной, включая initial.
// InitialAdditionsBuckets и InitialAgeBuckets учитывают только initial.
//
// Unattributed содержит число сохранений без предварительной отметки.
// Overflow указывает на переполнение счётчика или суммы. Значения
// накапливаются с момента создания модуля и сохраняются при смене роли
// и публикации отчёта.
type statsDirtyV1 struct {
	Causes                  []statsDirtyCauseV1 `json:"Causes"`
	Active                  *statsDirtyActiveV1 `json:"Active"`
	AdditionsBuckets        []uint64            `json:"AdditionsBuckets"`
	AgeBuckets              []uint64            `json:"AgeBuckets"`
	InitialAdditionsBuckets []uint64            `json:"InitialAdditionsBuckets"`
	InitialAgeBuckets       []uint64            `json:"InitialAgeBuckets"`
	Unattributed            int64               `json:"Unattributed"`
	Overflow                bool                `json:"Overflow"`
}

// repeatedMarks возвращает число отметок сверх одной на каждый период.
// Для открытого периода в periods передают 1. Если сумма отметок
// не превышает число периодов, результат равен нулю.
func repeatedMarks(sumMarks, periods int64) int64 {
	if sumMarks <= periods {
		return 0
	}
	return sumMarks - periods
}

// document формирует раздел DirtyPeriods отчёта PersistV2 по снимку
// статистики. Каждая гистограмма копируется в отдельный срез.
func (s *dirtySnapshot) document() *statsDirtyV1 {
	causes := make([]statsDirtyCauseV1, 0, dirtyCauseCount)
	for i := range s.causes {
		stats := s.causes[i]
		entry := statsDirtyCauseV1{
			Cause:         dirtyCauseNames[i],
			Periods:       stats.periods,
			SumMarks:      stats.sumMarks,
			RepeatedMarks: repeatedMarks(stats.sumMarks, stats.periods),
			SumAdditions:  stats.sumAdditions,
			SumAgeNs:      stats.sumAgeNS,
			SumWaitNs:     stats.sumWaitNS,
		}
		if stats.periods > 0 {
			minAdditions, maxAdditions := stats.minAdditions, stats.maxAdditions
			minMarks, maxMarks := stats.minMarks, stats.maxMarks
			minAge, maxAge := stats.minAgeNS, stats.maxAgeNS
			minWait, maxWait := stats.minWaitNS, stats.maxWaitNS
			entry.MinAdditions, entry.MaxAdditions = &minAdditions, &maxAdditions
			entry.MinMarks, entry.MaxMarks = &minMarks, &maxMarks
			entry.MinAgeNs, entry.MaxAgeNs = &minAge, &maxAge
			entry.MinWaitNs, entry.MaxWaitNs = &minWait, &maxWait
		}
		causes = append(causes, entry)
	}
	doc := &statsDirtyV1{
		Causes:                  causes,
		AdditionsBuckets:        slices.Clone(s.additionsAll[:]),
		AgeBuckets:              slices.Clone(s.agesAll[:]),
		InitialAdditionsBuckets: slices.Clone(s.initialAdds[:]),
		InitialAgeBuckets:       slices.Clone(s.initialAges[:]),
		Unattributed:            s.unattributed,
		Overflow:                s.overflow,
	}
	if s.active.present {
		doc.Active = &statsDirtyActiveV1{
			Cause:         dirtyCauseNames[s.active.cause],
			Marks:         s.active.marks,
			RepeatedMarks: repeatedMarks(s.active.marks, 1),
			Additions:     s.active.additions,
			AgeNs:         s.active.age.Nanoseconds(),
		}
	}
	return doc
}
