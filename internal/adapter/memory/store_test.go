package memory_test

import (
	"testing"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/adapter/storetest"
	"github.com/OKaluzny/recon/internal/port"
)

func TestStoreContract(t *testing.T) {
	storetest.Run(t, func(*testing.T) port.Store { return memory.NewStore() })
}

func TestCursorContract(t *testing.T) {
	storetest.RunCursors(t, func(*testing.T) port.CursorStore { return memory.NewStore() })
}

func TestBalanceContract(t *testing.T) {
	storetest.RunBalances(t, func(*testing.T) storetest.BalanceStore { return memory.NewStore() })
}
