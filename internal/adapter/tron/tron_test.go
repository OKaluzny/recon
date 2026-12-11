package tron

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// The USDT contract: a public, well-known pair of spellings of one
// address, used as the test vector of the codec.
const (
	usdtBase58 = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
	usdtHex    = "41a614f803b6fd780986a42c78ec9c7f77e6ded13c"
	usdtLog    = "a614f803b6fd780986a42c78ec9c7f77e6ded13c"
)

// Synthetic account hashes.
var (
	hashA = strings.Repeat("11", 20)
	hashB = strings.Repeat("22", 20)
)

func TestNormalizeAddress(t *testing.T) {
	for _, in := range []string{usdtBase58, usdtHex, strings.ToUpper(usdtHex), "  " + usdtBase58 + "\n"} {
		got, err := NormalizeAddress(in)
		if err != nil || got != usdtBase58 {
			t.Errorf("NormalizeAddress(%q) = %q, %v; want %q", in, got, err, usdtBase58)
		}
	}
	bad := map[string]string{
		"empty":              "",
		"one character off":  "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6u",
		"truncated":          usdtBase58[:33],
		"not base58 (0)":     "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj60",
		"hex without prefix": "00" + usdtHex[2:],
		"hex with junk":      "41zz" + usdtHex[4:],
		"ethereum style":     "0x" + usdtLog,
	}
	for name, in := range bad {
		if got, err := NormalizeAddress(in); err == nil {
			t.Errorf("%s: NormalizeAddress(%q) = %q, want an error", name, in, got)
		}
	}
}

func TestAddressRoundTrip(t *testing.T) {
	for _, hash := range []string{hashA, hashB, strings.Repeat("00", 20), strings.Repeat("ff", 20)} {
		addr, err := topicAddress(strings.Repeat("00", 12) + hash)
		if err != nil {
			t.Fatal(err)
		}
		if len(addr) != 34 || addr[0] != 'T' {
			t.Errorf("hash %s -> %q: not a 34-character T address", hash, addr)
		}
		back, err := decodeAddress(addr)
		if err != nil || fmt.Sprintf("%x", back) != hash {
			t.Errorf("hash %s -> %q -> %x, %v", hash, addr, back, err)
		}
	}
}

// node is a scripted HTTP node: per path, a list of responses served in
// order (the last one repeats).
type node struct {
	t   *testing.T
	mu  sync.Mutex
	on  map[string][]response
	got []request
}

type response struct {
	status int
	body   string
}

type request struct {
	path, body, apiKey string
}

func (n *node) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	n.mu.Lock()
	n.got = append(n.got, request{r.URL.Path, string(body), r.Header.Get("TRON-PRO-API-KEY")})
	queue := n.on[r.URL.Path]
	var resp response
	switch {
	case len(queue) == 0:
		resp = response{http.StatusNotFound, "no such endpoint in the test"}
	case len(queue) == 1:
		resp = queue[0]
	default:
		resp, n.on[r.URL.Path] = queue[0], queue[1:]
	}
	n.mu.Unlock()
	if r.Method != http.MethodPost {
		n.t.Errorf("%s %s: want POST", r.Method, r.URL.Path)
	}
	w.WriteHeader(resp.status)
	io.WriteString(w, resp.body)
}

func (n *node) requests(path string) []request {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []request
	for _, r := range n.got {
		if r.path == path {
			out = append(out, r)
		}
	}
	return out
}

const (
	pathHead  = "/wallet/getnowblock"
	pathInfos = "/wallet/gettransactioninfobyblocknum"
	pathBlock = "/wallet/getblockbynum"
)

func newClient(t *testing.T, on map[string][]response) (*Client, *node) {
	t.Helper()
	n := &node{t: t, on: on}
	srv := httptest.NewServer(n)
	t.Cleanup(srv.Close)
	c, err := New(srv.URL+"/", "test-key", usdtBase58)
	if err != nil {
		t.Fatal(err)
	}
	c.backoff = time.Millisecond
	return c, n
}

func ok(body string) []response { return []response{{http.StatusOK, body}} }

func block(number int64) string {
	return fmt.Sprintf(`{"blockID":"00ab","block_header":{"raw_data":{"number":%d,"timestamp":1796119200000}}}`, number)
}

func topic(hash string) string { return strings.Repeat("0", 24) + hash }

func amountData(hexAmount string) string {
	return strings.Repeat("0", 64-len(hexAmount)) + hexAmount
}

type logEntry struct {
	Address string   `json:"address"`
	Topics  []string `json:"topics"`
	Data    string   `json:"data"`
}

func transferLog(contract, from, to, hexAmount string) logEntry {
	return logEntry{contract, []string{transferTopic, topic(from), topic(to)}, amountData(hexAmount)}
}

func info(id string, blockNum int64, result string, logs ...logEntry) map[string]any {
	m := map[string]any{"id": id, "blockNumber": blockNum, "blockTimeStamp": 1796119200000,
		"receipt": map[string]any{"result": "SUCCESS"}}
	if result != "" {
		m["result"] = result
	}
	if logs != nil {
		m["log"] = logs
	}
	return m
}

func infos(t *testing.T, list ...map[string]any) string {
	t.Helper()
	b, err := json.Marshal(list)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestHead(t *testing.T) {
	c, n := newClient(t, map[string][]response{pathHead: ok(block(88656980))})
	head, err := c.Head(context.Background())
	if err != nil || head != 88656980 {
		t.Fatalf("Head = %d, %v", head, err)
	}
	if got := n.requests(pathHead); len(got) != 1 || got[0].apiKey != "test-key" {
		t.Errorf("requests = %+v, want one with the API key", got)
	}

	for name, body := range map[string]string{
		"empty object": `{}`,
		"not json":     `<html>bad gateway</html>`,
		"error object": `{"Error":"class java.lang.NullPointerException"}`,
	} {
		c, _ := newClient(t, map[string][]response{pathHead: ok(body)})
		if head, err := c.Head(context.Background()); err == nil {
			t.Errorf("%s: Head = %d, want an error", name, head)
		}
	}
}

func TestTransfers(t *testing.T) {
	const otherContract = "3333333333333333333333333333333333333333"
	approval := logEntry{usdtLog, []string{
		"8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925", topic(hashA), topic(hashB)}, amountData("1")}
	body := infos(t,
		// Not a contract call: no logs at all.
		info("tx-plain", 500, ""),
		// A swap: another token moves first, then USDT. The index counts
		// every log of the transaction.
		info("tx-swap", 500, "",
			transferLog(otherContract, hashA, hashB, "ff"),
			approval,
			transferLog(usdtLog, hashA, hashB, "5f5e100")),
		// A reverted transaction moved nothing.
		info("tx-failed", 500, "FAILED", transferLog(usdtLog, hashA, hashB, "1")),
		// Two transfers in one transaction; the largest possible amount.
		info("tx-batch", 500, "",
			transferLog(strings.ToUpper(usdtLog), hashB, hashA, "1"),
			transferLog(usdtLog, hashB, hashA, strings.Repeat("f", 64))),
	)
	c, n := newClient(t, map[string][]response{pathInfos: ok(body)})
	got, err := c.Transfers(context.Background(), 500)
	if err != nil {
		t.Fatal(err)
	}

	addrA, _ := topicAddress(topic(hashA))
	addrB, _ := topicAddress(topic(hashB))
	want := []struct {
		tx           string
		index        int
		from, to, am string
	}{
		{"tx-swap", 2, addrA, addrB, "100000000"},
		{"tx-batch", 0, addrB, addrA, "1"},
		{"tx-batch", 1, addrB, addrA, "115792089237316195423570985008687907853269984665640564039457584007913129639935"},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d transfers %+v, want %d", len(got), got, len(want))
	}
	at := time.UnixMilli(1796119200000).UTC()
	for i, w := range want {
		g := got[i]
		if g.TxID != w.tx || g.LogIndex != w.index || g.From != w.from || g.To != w.to ||
			g.Amount.String() != w.am || !g.Time.Equal(at) {
			t.Errorf("transfer %d = %+v, want %+v", i, g, w)
		}
	}
	if reqs := n.requests(pathInfos); len(reqs) != 1 || reqs[0].body != `{"num":500}` {
		t.Errorf("requests = %+v", reqs)
	}
	if reqs := n.requests(pathBlock); len(reqs) != 0 {
		t.Errorf("a block with transactions needs no existence check, got %+v", reqs)
	}
}

// An empty answer is trusted only when the node proves it has the block.
func TestTransfersOfAnEmptyBlock(t *testing.T) {
	for _, empty := range []string{`[]`, `{}`, " [] \n"} {
		c, n := newClient(t, map[string][]response{pathInfos: ok(empty), pathBlock: ok(block(500))})
		got, err := c.Transfers(context.Background(), 500)
		if err != nil || len(got) != 0 {
			t.Errorf("%q with the block present: %+v, %v", empty, got, err)
		}
		if reqs := n.requests(pathBlock); len(reqs) != 1 || reqs[0].body != `{"num":500}` {
			t.Errorf("%q: existence check = %+v", empty, reqs)
		}

		for name, answer := range map[string]string{"no block": `{}`, "another block": block(499)} {
			c, _ := newClient(t, map[string][]response{pathInfos: ok(empty), pathBlock: ok(answer)})
			if got, err := c.Transfers(context.Background(), 500); err == nil {
				t.Errorf("%q, %s: Transfers = %+v, want an error", empty, name, got)
			}
		}
	}
}

func TestTransfersRejectsWhatItDoesNotUnderstand(t *testing.T) {
	short := transferLog(usdtLog, hashA, hashB, "1")
	short.Topics = short.Topics[:2]
	badSender := transferLog(usdtLog, hashA, hashB, "1")
	badSender.Topics[1] = "abc"
	noAmount := transferLog(usdtLog, hashA, hashB, "1")
	noAmount.Data = ""
	longAmount := transferLog(usdtLog, hashA, hashB, "1")
	longAmount.Data += "00"
	noTime := info("tx", 500, "", transferLog(usdtLog, hashA, hashB, "1"))
	delete(noTime, "blockTimeStamp")

	bad := map[string]string{
		"not json":            `<html>bad gateway</html>`,
		"error object":        `{"Error":"request credit rate exceeded"}`,
		"unexpected object":   `{"result":"ok"}`,
		"wrong block":         infos(t, info("tx", 499, "", transferLog(usdtLog, hashA, hashB, "1"))),
		"two topics":          infos(t, info("tx", 500, "", short)),
		"malformed sender":    infos(t, info("tx", 500, "", badSender)),
		"no amount":           infos(t, info("tx", 500, "", noAmount)),
		"amount of 33 bytes":  infos(t, info("tx", 500, "", longAmount)),
		"no block time":       infos(t, noTime),
		"amount as a number":  `[{"id":"tx","blockNumber":500,"blockTimeStamp":1,"log":[{"address":"` + usdtLog + `","topics":["` + transferTopic + `","` + topic(hashA) + `","` + topic(hashB) + `"],"data":12.5}]}]`,
		"transaction w/o id":  infos(t, info("", 500, "", transferLog(usdtLog, hashA, hashB, "1"))),
		"block number absent": `[{"id":"tx","log":[]}]`,
	}
	for name, body := range bad {
		c, _ := newClient(t, map[string][]response{pathInfos: ok(body), pathBlock: ok(block(500))})
		if got, err := c.Transfers(context.Background(), 500); err == nil {
			t.Errorf("%s: Transfers = %+v, want an error", name, got)
		}
	}
}

func TestRetries(t *testing.T) {
	limited := response{http.StatusTooManyRequests, `{"Error":"request credit rate exceeded the allowed_credit"}`}
	down := response{http.StatusBadGateway, "bad gateway"}

	// Passing failures are retried.
	c, n := newClient(t, map[string][]response{pathHead: {limited, down, {http.StatusOK, block(7)}}})
	if head, err := c.Head(context.Background()); err != nil || head != 7 {
		t.Errorf("Head after 429 and 502 = %d, %v", head, err)
	}
	if got := len(n.requests(pathHead)); got != 3 {
		t.Errorf("%d requests, want 3", got)
	}

	// A node that stays down fails after a bounded number of attempts.
	c, n = newClient(t, map[string][]response{pathHead: {limited}})
	_, err := c.Head(context.Background())
	if err == nil || !strings.Contains(err.Error(), "429") {
		t.Errorf("Head on a limited node = %v", err)
	}
	if got := len(n.requests(pathHead)); got != c.attempts {
		t.Errorf("%d requests, want %d", got, c.attempts)
	}

	// A request the node rejects is not repeated.
	c, n = newClient(t, map[string][]response{pathHead: {{http.StatusBadRequest, "bad request"}}})
	if _, err := c.Head(context.Background()); err == nil {
		t.Error("Head on 400: nil error")
	}
	if got := len(n.requests(pathHead)); got != 1 {
		t.Errorf("%d requests after 400, want 1", got)
	}

	// A shutdown does not wait out the backoff.
	c, _ = newClient(t, map[string][]response{pathHead: {down}})
	c.backoff = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Head(ctx); err == nil {
		t.Error("Head with a cancelled context: nil error")
	}
	if time.Since(start) > 5*time.Second {
		t.Error("Head ignored the context during backoff")
	}
}

func TestNewRejectsBadInput(t *testing.T) {
	if _, err := New("https://node.example", "", "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6u"); err == nil {
		t.Error("a contract address with a wrong checksum was accepted")
	}
	if _, err := New("node.example", "", usdtBase58); err == nil {
		t.Error("a url without a scheme was accepted")
	}
	c, err := New("https://node.example", "", usdtHex)
	if err != nil || c.contract != usdtLog {
		t.Errorf("contract in hex: %+v, %v", c, err)
	}
}

const (
	pathSolid   = "/walletsolidity/getnowblock"
	pathBalance = "/walletsolidity/triggerconstantcontract"
)

func TestSolidBlock(t *testing.T) {
	c, _ := newClient(t, map[string][]response{pathSolid: ok(block(88658518))})
	n, at, err := c.SolidBlock(context.Background())
	if err != nil || n != 88658518 || !at.Equal(time.UnixMilli(1796119200000)) {
		t.Errorf("SolidBlock = %d, %v, %v", n, at, err)
	}
	for name, body := range map[string]string{"empty": `{}`, "no time": `{"blockID":"ab","block_header":{"raw_data":{"number":5}}}`} {
		c, _ := newClient(t, map[string][]response{pathSolid: ok(body)})
		if n, _, err := c.SolidBlock(context.Background()); err == nil {
			t.Errorf("%s: SolidBlock = %d, want an error", name, n)
		}
	}
}

func TestTokenBalance(t *testing.T) {
	result := func(hexAmount string) string {
		return `{"result":{"result":true},"constant_result":["` + amountData(hexAmount) + `"],"transaction":{"ret":[{}]}}`
	}
	holder, _ := topicAddress(topic(hashA))

	c, n := newClient(t, map[string][]response{pathBalance: ok(result("5f5e100"))})
	got, err := c.TokenBalance(context.Background(), holder)
	if err != nil || got.String() != "100000000" {
		t.Fatalf("TokenBalance = %s, %v", got, err)
	}
	// The request names the token contract and the holder, and nothing else.
	var req map[string]string
	if reqs := n.requests(pathBalance); len(reqs) != 1 {
		t.Fatalf("requests = %+v", reqs)
	} else if err := json.Unmarshal([]byte(reqs[0].body), &req); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"owner_address":     "41" + hashA,
		"contract_address":  usdtHex,
		"function_selector": "balanceOf(address)",
		"parameter":         topic(hashA),
	}
	if len(req) != len(want) {
		t.Errorf("request = %v, want %v", req, want)
	}
	for k, v := range want {
		if req[k] != v {
			t.Errorf("request[%s] = %q, want %q", k, req[k], v)
		}
	}

	c, _ = newClient(t, map[string][]response{pathBalance: ok(result(strings.Repeat("f", 64)))})
	if got, err := c.TokenBalance(context.Background(), "41"+hashA); err != nil ||
		got.String() != "115792089237316195423570985008687907853269984665640564039457584007913129639935" {
		t.Errorf("largest balance, hex address = %s, %v", got, err)
	}
	c, _ = newClient(t, map[string][]response{pathBalance: ok(result("0"))})
	if got, err := c.TokenBalance(context.Background(), holder); err != nil || got.Sign() != 0 {
		t.Errorf("zero balance = %s, %v", got, err)
	}

	bad := map[string]string{
		// "Smart contract is not exist." in hex, as the node sends it.
		"rejected call":   `{"result":{"code":"CONTRACT_VALIDATE_ERROR","message":"536d61727420636f6e7472616374206973206e6f742065786973742e"}}`,
		"no result":       `{"result":{"result":true},"constant_result":[]}`,
		"two results":     `{"result":{"result":true},"constant_result":["` + amountData("1") + `","` + amountData("2") + `"]}`,
		"short result":    `{"result":{"result":true},"constant_result":["01"]}`,
		"empty object":    `{}`,
		"not json":        `<html>`,
		"result is false": `{"result":{"result":false},"constant_result":["` + amountData("1") + `"]}`,
	}
	for name, body := range bad {
		c, _ := newClient(t, map[string][]response{pathBalance: ok(body)})
		got, err := c.TokenBalance(context.Background(), holder)
		if err == nil {
			t.Errorf("%s: TokenBalance = %s, want an error", name, got)
		}
		if name == "rejected call" && !strings.Contains(err.Error(), "Smart contract is not exist") {
			t.Errorf("rejected call: error %q does not carry the node's message", err)
		}
	}
	c, n = newClient(t, map[string][]response{pathBalance: ok(result("1"))})
	if _, err := c.TokenBalance(context.Background(), "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6u"); err == nil {
		t.Error("an address with a wrong checksum was sent to the node")
	}
	if len(n.requests(pathBalance)) != 0 {
		t.Error("a request went out for an invalid address")
	}
}
