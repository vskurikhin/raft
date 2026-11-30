package transp

// Общий генератор принятого корпуса составов (Q) и чтение corpus.csv.
// Текст после строки package совпадает с копиями в pkg/raft/store и
// pkg/raft/transp; совпадение проверяет тест хранилища по SHA-256.

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
)

// c1025CorpusEnv — путь к принятому corpus.csv. Без него тесты корпуса
// пропускаются явно; встроенные эталоны проверяются всегда.
const c1025CorpusEnv = "CODEC1025_CORPUS"

// c1025Row — строка corpus.csv с нужными тестам полями.
type c1025Row struct {
	ID, Kind, Area, CaseID, Params, ExpectedSHA, ExpectedHex, Package, Test string
}

func c1025LoadCorpus(t *testing.T) []c1025Row {
	t.Helper()
	path := os.Getenv(c1025CorpusEnv)
	if path == "" {
		t.Skipf("%s не задан: проверка по принятому корпусу не выполняется", c1025CorpusEnv)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) < 2 {
		t.Fatal("corpus.csv is empty")
	}
	index := make(map[string]int, len(records[0]))
	for i, name := range records[0] {
		index[name] = i
	}
	rows := make([]c1025Row, 0, len(records)-1)
	for _, r := range records[1:] {
		rows = append(rows, c1025Row{
			ID: r[index["row_id"]], Kind: r[index["kind"]], Area: r[index["area"]],
			CaseID: r[index["case_id"]], Params: r[index["params"]],
			ExpectedSHA: r[index["expected_sha256"]], ExpectedHex: r[index["expected_hex"]],
			Package: r[index["package"]], Test: r[index["test_or_bench"]],
		})
	}
	return rows
}

// c1025Rows отбирает строки, назначенные тесту test в пакете pkg.
func c1025Rows(rows []c1025Row, pkg, test string) []c1025Row {
	var out []c1025Row
	for _, r := range rows {
		if slicesContainsField(r.Package, pkg) && slicesContainsField(r.Test, test) {
			out = append(out, r)
		}
	}
	return out
}

func slicesContainsField(list, want string) bool {
	for _, item := range strings.Split(list, ";") {
		if item == want {
			return true
		}
	}
	return false
}

// c1025Server — сервер корпуса до любого кодека.
type c1025Server struct {
	ID       int
	Suffrage int
	Address  string
}

// c1025QServers строит состав Q-<comp>-n<n>-<cls> по правилам корпуса.
func c1025QServers(comp string, n int, cls string) []c1025Server {
	voters := n
	if comp == "N" {
		voters = max(1, (n+1)/2)
	}
	servers := make([]c1025Server, 0, n)
	for i := 1; i <= n; i++ {
		suffrage := 2
		if i <= voters {
			suffrage = 1
		}
		servers = append(servers, c1025Server{ID: i, Suffrage: suffrage, Address: c1025Addr(cls, i)})
	}
	return servers
}

// c1025ParseQ разбирает имя состава вида Q-V-n3-D32.
func c1025ParseQ(caseID string) ([]c1025Server, error) {
	parts := strings.Split(caseID, "-")
	if len(parts) != 4 || parts[0] != "Q" || !strings.HasPrefix(parts[2], "n") {
		return nil, fmt.Errorf("not a Q case: %s", caseID)
	}
	n, err := strconv.Atoi(parts[2][1:])
	if err != nil {
		return nil, err
	}
	return c1025QServers(parts[1], n, parts[3]), nil
}

func c1025Addr(cls string, i int) string {
	port := 10000 + i
	switch {
	case strings.HasPrefix(cls, "D"):
		target, err := strconv.Atoi(cls[1:])
		if err != nil {
			panic(err)
		}
		return c1025DNSAddr(target, i)
	case cls == "I4":
		return fmt.Sprintf("127.0.0.1:%d", port)
	case cls == "I6":
		return fmt.Sprintf("[::1]:%d", port)
	default:
		panic("unknown address class " + cls)
	}
}

// c1025DNSAddr — host:port длиной ровно target, метки не длиннее 63.
func c1025DNSAddr(target, i int) string {
	hostLen := target - 6
	k, content := 1, 0
	for {
		content = hostLen - (k - 1)
		if 63*(k-1) < content && content <= 63*k {
			break
		}
		k++
	}
	text := strings.Repeat("a", content-6) + fmt.Sprintf("%06d", i)
	labels := make([]string, 0, k)
	for j := 0; j < len(text); j += 63 {
		labels = append(labels, text[j:min(j+63, len(text))])
	}
	return strings.Join(labels, ".") + ":" + strconv.Itoa(10000+i)
}

// c1025Config переводит сервер корпуса в тип состава пакета.
func c1025Config(servers []c1025Server) c1025Configuration {
	var cfg c1025Configuration
	for _, s := range servers {
		cfg.ConfigServers = append(cfg.ConfigServers, c1025ConfigServer{
			ID: c1025ServerID(s.ID), Suffrage: c1025Suffrage(s.Suffrage), Address: c1025Address(s.Address),
		})
	}
	return cfg
}

// c1025CanonX — независимое ожидаемое X: текст до любых bytes кодека.
func c1025CanonX(servers []c1025Server) string {
	var b strings.Builder
	b.WriteString("Configuration/v1\n")
	for _, s := range servers {
		fmt.Fprintf(&b, "ID=%d;Suffrage=%d;Address=%s\n", s.ID, s.Suffrage, s.Address)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}
