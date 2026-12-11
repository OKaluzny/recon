// Package tron reads TRC-20 transfers from the HTTP API of a Tron node
// (java-tron "wallet" endpoints, as served by a full node or TronGrid).
// It implements ingest.TronNode. It only reads: the service holds no
// keys and sends no transactions.
package tron

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"time"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/ingest"
)

// transferTopic is keccak256("Transfer(address,address,uint256)"), the
// first topic of every TRC-20 Transfer log.
const transferTopic = "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

// maxBody bounds one response. A full block of transaction infos is a
// few megabytes.
const maxBody = 64 << 20

// Client talks to one node.
type Client struct {
	base     string
	apiKey   string
	contract string // 20-byte account hash of the token contract, hex, as in logs
	http     *http.Client
	attempts int
	backoff  time.Duration // doubled after every failed attempt
}

var _ ingest.TronNode = (*Client)(nil)

// New returns a client for the node at baseURL that watches the token
// contract (base58 or hex). apiKey may be empty; public gateways limit
// anonymous clients hard.
func New(baseURL, apiKey, contract string) (*Client, error) {
	addr, err := NormalizeAddress(contract)
	if err != nil {
		return nil, fmt.Errorf("token contract: %w", err)
	}
	hash, err := decodeAddress(addr)
	if err != nil {
		return nil, fmt.Errorf("token contract: %w", err)
	}
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		return nil, fmt.Errorf("node url %q: want http:// or https://", baseURL)
	}
	return &Client{
		base:     strings.TrimRight(baseURL, "/"),
		apiKey:   apiKey,
		contract: hex.EncodeToString(hash),
		http:     &http.Client{Timeout: 30 * time.Second},
		attempts: 5,
		backoff:  time.Second,
	}, nil
}

// Head returns the number of the latest block of the node.
func (c *Client) Head(ctx context.Context) (int64, error) {
	body, err := c.post(ctx, "/wallet/getnowblock", nil)
	if err != nil {
		return 0, err
	}
	n, ok, err := blockNumber(body)
	if err != nil {
		return 0, fmt.Errorf("getnowblock: %w", err)
	}
	if !ok {
		return 0, errors.New("getnowblock: response has no block number")
	}
	return n, nil
}

// blockNumber reads the number out of a block. ok is false when the
// response is not a block (the node answers {} for a block it lacks).
func blockNumber(body []byte) (n int64, ok bool, err error) {
	var block struct {
		BlockID string `json:"blockID"`
		Header  struct {
			Raw struct {
				Number int64 `json:"number"`
			} `json:"raw_data"`
		} `json:"block_header"`
	}
	if err := json.Unmarshal(body, &block); err != nil {
		return 0, false, err
	}
	return block.Header.Raw.Number, block.BlockID != "", nil
}

type txInfo struct {
	ID             string `json:"id"`
	BlockNumber    int64  `json:"blockNumber"`
	BlockTimeStamp int64  `json:"blockTimeStamp"` // milliseconds
	Result         string `json:"result"`         // "FAILED", or absent on success
	Log            []struct {
		Address string   `json:"address"`
		Topics  []string `json:"topics"`
		Data    string   `json:"data"`
	} `json:"log"`
}

// Transfers returns the Transfer logs of the token in one block, in
// block order.
func (c *Client) Transfers(ctx context.Context, block int64) ([]ingest.TronTransfer, error) {
	body, err := c.post(ctx, "/wallet/gettransactioninfobyblocknum", map[string]int64{"num": block})
	if err != nil {
		return nil, err
	}
	var infos []txInfo
	if trimmed := bytes.TrimSpace(body); !bytes.Equal(trimmed, []byte("{}")) {
		if err := json.Unmarshal(trimmed, &infos); err != nil {
			return nil, fmt.Errorf("transaction infos: %w", err)
		}
	}
	if len(infos) == 0 {
		// An empty answer means "no transactions" and also "this node does
		// not have the block yet" (a gateway may route to a node that lags).
		// Taking the second for the first would skip the block for ever.
		if err := c.requireBlock(ctx, block); err != nil {
			return nil, err
		}
		return nil, nil
	}

	var out []ingest.TronTransfer
	for _, info := range infos {
		if info.BlockNumber != block {
			return nil, fmt.Errorf("transaction %s belongs to block %d", info.ID, info.BlockNumber)
		}
		if info.Result == "FAILED" {
			continue
		}
		for i, l := range info.Log {
			if !strings.EqualFold(l.Address, c.contract) || len(l.Topics) == 0 || l.Topics[0] != transferTopic {
				continue
			}
			tr, err := parseTransfer(l.Topics, l.Data)
			if err != nil {
				return nil, fmt.Errorf("transaction %s log %d: %w", info.ID, i, err)
			}
			if info.ID == "" || info.BlockTimeStamp <= 0 {
				return nil, fmt.Errorf("transaction %q: no id or block time", info.ID)
			}
			tr.TxID, tr.LogIndex = info.ID, i
			tr.Time = time.UnixMilli(info.BlockTimeStamp).UTC()
			out = append(out, tr)
		}
	}
	return out, nil
}

func (c *Client) requireBlock(ctx context.Context, block int64) error {
	body, err := c.post(ctx, "/wallet/getblockbynum", map[string]int64{"num": block})
	if err != nil {
		return err
	}
	n, ok, err := blockNumber(body)
	if err != nil {
		return fmt.Errorf("getblockbynum: %w", err)
	}
	if !ok || n != block {
		return fmt.Errorf("the node does not have block %d yet", block)
	}
	return nil
}

func parseTransfer(topics []string, data string) (ingest.TronTransfer, error) {
	if len(topics) != 3 {
		return ingest.TronTransfer{}, fmt.Errorf("transfer log has %d topics, want 3", len(topics))
	}
	from, err := topicAddress(topics[1])
	if err != nil {
		return ingest.TronTransfer{}, fmt.Errorf("sender: %w", err)
	}
	to, err := topicAddress(topics[2])
	if err != nil {
		return ingest.TronTransfer{}, fmt.Errorf("recipient: %w", err)
	}
	raw, err := hex.DecodeString(data)
	if err != nil || len(raw) != 32 {
		return ingest.TronTransfer{}, fmt.Errorf("amount %q: want 32 bytes of hex", data)
	}
	amount, err := domain.ParseAmount(new(big.Int).SetBytes(raw).String())
	if err != nil {
		return ingest.TronTransfer{}, err
	}
	return ingest.TronTransfer{From: from, To: to, Amount: amount}, nil
}

// post sends one request and returns the response body. It retries what
// can pass: network errors, 429 and 5xx.
func (c *Client) post(ctx context.Context, path string, payload any) ([]byte, error) {
	var reqBody []byte
	if payload != nil {
		var err error
		if reqBody, err = json.Marshal(payload); err != nil {
			return nil, err
		}
	}
	wait := c.backoff
	var lastErr error
	for attempt := 1; attempt <= c.attempts; attempt++ {
		if attempt > 1 {
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("%s: %w (last error: %v)", path, ctx.Err(), lastErr)
			case <-time.After(wait):
			}
			wait *= 2
		}
		body, retry, err := c.do(ctx, path, reqBody)
		if err == nil {
			return body, nil
		}
		lastErr = err
		if !retry || ctx.Err() != nil {
			break
		}
	}
	return nil, fmt.Errorf("%s: %w", path, lastErr)
}

func (c *Client) do(ctx context.Context, path string, reqBody []byte) (body []byte, retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(reqBody))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.apiKey != "" {
		req.Header.Set("TRON-PRO-API-KEY", c.apiKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()
	body, err = io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, true, err
	}
	if len(body) > maxBody {
		return nil, false, fmt.Errorf("response is larger than %d bytes", maxBody)
	}
	if resp.StatusCode != http.StatusOK {
		retry = resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return nil, retry, fmt.Errorf("status %d: %s", resp.StatusCode, snippet(body))
	}
	// The node reports some failures with status 200 and {"Error": "…"}.
	var failure struct {
		Error string `json:"Error"`
	}
	if json.Unmarshal(body, &failure) == nil && failure.Error != "" {
		return nil, false, fmt.Errorf("node error: %s", snippet([]byte(failure.Error)))
	}
	return body, false, nil
}

func snippet(b []byte) string {
	const limit = 200
	s := strings.TrimSpace(string(b))
	if len(s) > limit {
		s = s[:limit] + "…"
	}
	return s
}

var _ ingest.TronBalanceNode = (*Client)(nil)

// SolidBlock returns the newest block the node treats as irreversible.
// Balances are read against that state, never against the unconfirmed
// head.
func (c *Client) SolidBlock(ctx context.Context) (int64, time.Time, error) {
	body, err := c.post(ctx, "/walletsolidity/getnowblock", nil)
	if err != nil {
		return 0, time.Time{}, err
	}
	var block struct {
		BlockID string `json:"blockID"`
		Header  struct {
			Raw struct {
				Number    int64 `json:"number"`
				Timestamp int64 `json:"timestamp"` // milliseconds
			} `json:"raw_data"`
		} `json:"block_header"`
	}
	if err := json.Unmarshal(body, &block); err != nil {
		return 0, time.Time{}, fmt.Errorf("solid block: %w", err)
	}
	if block.BlockID == "" || block.Header.Raw.Timestamp <= 0 {
		return 0, time.Time{}, errors.New("solid block: response is not a block")
	}
	return block.Header.Raw.Number, time.UnixMilli(block.Header.Raw.Timestamp).UTC(), nil
}

// balanceOfSelector is the first four bytes of keccak256("balanceOf(address)").
const balanceOfSelector = "balanceOf(address)"

// TokenBalance returns the token balance of an address (base58 or hex)
// in the irreversible state. It is a constant call: nothing is signed
// and nothing is sent.
func (c *Client) TokenBalance(ctx context.Context, address string) (domain.Amount, error) {
	addr, err := NormalizeAddress(address)
	if err != nil {
		return domain.Amount{}, err
	}
	hash, err := decodeAddress(addr)
	if err != nil {
		return domain.Amount{}, err
	}
	owner := hex.EncodeToString(append([]byte{addressPrefix}, hash...))
	body, err := c.post(ctx, "/walletsolidity/triggerconstantcontract", map[string]string{
		"owner_address":     owner,
		"contract_address":  hex.EncodeToString([]byte{addressPrefix}) + c.contract,
		"function_selector": balanceOfSelector,
		"parameter":         strings.Repeat("0", 24) + hex.EncodeToString(hash),
	})
	if err != nil {
		return domain.Amount{}, err
	}
	var resp struct {
		Result struct {
			Result  bool   `json:"result"`
			Code    string `json:"code"`
			Message string `json:"message"` // hex of a text
		} `json:"result"`
		Constant []string `json:"constant_result"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return domain.Amount{}, fmt.Errorf("balance call: %w", err)
	}
	if !resp.Result.Result {
		msg := resp.Result.Message
		if text, err := hex.DecodeString(msg); err == nil {
			msg = string(text)
		}
		return domain.Amount{}, fmt.Errorf("balance call rejected: %s %s", resp.Result.Code, snippet([]byte(msg)))
	}
	if len(resp.Constant) != 1 {
		return domain.Amount{}, fmt.Errorf("balance call: %d results, want 1", len(resp.Constant))
	}
	raw, err := hex.DecodeString(resp.Constant[0])
	if err != nil || len(raw) != 32 {
		return domain.Amount{}, fmt.Errorf("balance call: result %q: want 32 bytes of hex", snippet([]byte(resp.Constant[0])))
	}
	return domain.ParseAmount(new(big.Int).SetBytes(raw).String())
}
