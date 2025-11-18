package hotload

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// mockDriverForDeadlock is a mock driver for deadlock testing
type mockDriverForDeadlock struct{}

func (d *mockDriverForDeadlock) Open(name string) (driver.Conn, error) {
	return &mockConnForDeadlock{}, nil
}

type mockConnForDeadlock struct {
	mu     sync.Mutex
	closed bool
}

func (c *mockConnForDeadlock) Prepare(query string) (driver.Stmt, error) {
	return nil, driver.ErrSkip
}

func (c *mockConnForDeadlock) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func (c *mockConnForDeadlock) Begin() (driver.Tx, error) {
	return &mockTxForDeadlock{}, nil
}

type mockTxForDeadlock struct{}

func (t *mockTxForDeadlock) Commit() error {
	return nil
}

func (t *mockTxForDeadlock) Rollback() error {
	return nil
}

// TestRealDeadlockWithActualCode reproduces the ABBA deadlock between valueChanged and Close
//
// DEADLOCK PATTERN:
//
//	Goroutine 1 (Close/Commit):  holds c.mu → needs cg.mu (in afterClose/remove)
//	Goroutine 2 (valueChanged):  holds cg.mu → needs c.mu (in resetConnections/Reset)
//
// Run with: go test -timeout 15s -run TestRealDeadlockWithActualCode -v
func TestRealDeadlockWithActualCode(t *testing.T) {
	t.Log("═══════════════════════════════════════════════════════════════")
	t.Log("  HOTLOAD DEADLOCK REPRODUCTION TEST")
	t.Log("  - G167 (valueChanged): cg.mu → c.mu")
	t.Log("  - G10358230 (Close): c.mu → cg.mu")
	t.Log("═══════════════════════════════════════════════════════════════")
	t.Log("")

	// Register our mock driver
	RegisterSQLDriver("mockdeadlock", &mockDriverForDeadlock{})

	// Create a temporary config file
	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "config.txt")

	// Write initial config
	if err := os.WriteFile(configFile, []byte("mockdeadlock:initial"), 0644); err != nil {
		t.Fatalf("❌ Failed to create config file: %v", err)
	}

	t.Logf("✓ Config file: %s", configFile)

	// Open hotload connection with fsnotify
	dsn := fmt.Sprintf("fsnotify://mockdeadlock%s", configFile)
	t.Logf("✓ DSN: %s", dsn)

	db, err := sql.Open("hotload", dsn)
	if err != nil {
		t.Fatalf("❌ Failed to open hotload connection: %v", err)
	}

	// Force connections to be closed immediately instead of being pooled
	db.SetMaxIdleConns(0)                       // Don't keep any idle connections
	db.SetMaxOpenConns(1)                       // Only allow 1 connection at a time
	db.SetConnMaxLifetime(1 * time.Millisecond) // Expire connections immediately

	// Give the file watcher time to start
	time.Sleep(200 * time.Millisecond)

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Logf("❌ [G1-Commit] Failed to get conn: %v", err)
		return
	}
	defer db.Close()

	var wg sync.WaitGroup

	testDeadlockMode = true
	// ═══════════════════════════════════════════════════════════════
	// GOROUTINE 1: Transaction Commit → Close (simulates G10358230)
	// Path: Commit() → Close() → close() → afterClose(remove)
	// Locks: Will acquire c.mu, then afterClose needs cg.mu
	// ═══════════════════════════════════════════════════════════════
	wg.Add(1)
	go func() {
		defer wg.Done()

		tx, err := conn.BeginTx(context.Background(), &sql.TxOptions{})
		if err != nil {
			t.Logf("❌ [G1-Commit] Failed to begin tx: %v", err)
			conn.Close()
			return
		}

		// Wait for G2 to trigger valueChanged
		time.Sleep(1 * time.Second)

		if err := tx.Commit(); err != nil {
			t.Logf("⚠️  [G1-Commit] Commit error: %v", err)
		}
		fmt.Printf("B4: -------------- Close -------------- \n")
		conn.Close()
		fmt.Printf("AR: -------------- Close -------------- \n")
	}()

	// ═══════════════════════════════════════════════════════════════
	// GOROUTINE 2: Config Change → valueChanged (simulates G167)
	// Path: fsnotify event → valueChanged() → resetConnections() → Reset()
	// Locks: Will acquire cg.mu, then Reset needs c.mu
	// ═══════════════════════════════════════════════════════════════
	wg.Add(1)
	go func() {
		defer wg.Done()

		newConfig := []byte("mockdeadlock:updated")
		if err := os.WriteFile(configFile, newConfig, 0644); err != nil {
			t.Logf("❌ [G2-Config] Failed to write config: %v", err)
			return
		}
		// Wait for fsnotify to process
		time.Sleep(50 * time.Millisecond)
	}()

	// Let goroutines finish or timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	time.Sleep(15 * time.Second)
	select {
	case <-done:
		t.Log("───────────────────────────────────────────────────────────────")
		t.Log("✓ Test completed - all goroutines finished without deadlock")
		t.Log("───────────────────────────────────────────────────────────────")
		return

	case <-time.After(30 * time.Second):
		t.Log("───────────────────────────────────────────────────────────────")
		t.Log("⚠️  DEADLOCK CONFIRMED - goroutines still blocked after 30s")
		t.Log("───────────────────────────────────────────────────────────────")
		return
	}
}
