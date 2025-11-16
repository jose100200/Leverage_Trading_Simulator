// Leverage Trading Simulator
// A simple simulation of a leveraged position with PnL, equity tracking, and liquidation logic
// Demonstrates Go concurrency: goroutines, channels, select, context-based shutdown

package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type PriceUpdate struct {
	Price float64 // Current price
	Time  time.Time // When price was updated
}

// Position represents a single leveraged position
type Position struct {
	EntryPrice float64 // Price where we entered the trade
	Size       float64 // Positive = long, Negative = short
	Leverage   float64 // E.g. 5x, 10x
	Margin     float64 // If we lose more than this, liquidation 
}


// Goroutine 1: Price Feed
// PriceFeed simulates a price that moves randomly over time
// It sends PriceUpdate values into the prices channel
// prices chan<- PriceUpdate is the send-only channel to send price updates to
func priceFeed(ctx context.Context, prices chan<- PriceUpdate, wg *sync.WaitGroup) {
	defer wg.Done()

	price := 1000.0 // Start the price at 1000.0 (like $1000)

	for {
		select {
		case <-ctx.Done(): 
			fmt.Println("[PRICE FEED] stopping")
			return
		default: 
			// Random walk: move price slightly up or down
			change := rand.NormFloat64() * 2 // ??? 
			price += change // += means price = price + change

			update := PriceUpdate{
				Price: price,
				Time:  time.Now(),
			}

			// Send it to the prices channel
			prices <- update

			// Sleep a bit so output is readable
			time.Sleep(300 * time.Millisecond)
		}
	}
}

// PnL & liquidation helpers

// UnrealizedPnL calculates current profit/loss of the position
func unrealizedPnL(pos Position, currentPrice float64) float64 { 
	// For a long: PnL = (currentPrice - entryPrice) * size * leverage
	priceDiff := currentPrice - pos.EntryPrice
	// We multiply by size and leverage to get total PnL
	return priceDiff * pos.Size * pos.Leverage
}

// isLiquidated checks if losses >= margin
func isLiquidated(pos Position, currentPrice float64) bool {
	pnl := unrealizedPnL(pos, currentPrice)
	equity := pos.Margin + pnl // Equity is margin + PnL
	return equity <= 0 // Liquidated if equity is zero or negative
}

// Goroutine 2: Risk Engine
// RiskEngine listens to price updates and checks PnL and liquidation, monitors the position
// It sends human-readable messages into events channel
// prices <-chan PriceUpdate is the receive-only channel to get price updates from
// events chan<- string is the send-only channel to send event messages to
// pos Position is the position to monitor
func riskEngine(ctx context.Context, prices <-chan PriceUpdate, events chan<- string, pos Position, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("[RISK] stopping")
			return

		case pu := <-prices: // Receive price update from prices channel
			pnl := unrealizedPnL(pos, pu.Price) // Compute PnL and equity at this new price
			equity := pos.Margin + pnl

			msg := fmt.Sprintf(
				"[RISK] Price: %.2f | PnL: %.2f | Equity: %.2f",
				pu.Price, pnl, equity,
			)
			// Send the message to events channel
			events <- msg

			if isLiquidated(pos, pu.Price) { 
				events <- fmt.Sprintf(
					"[LIQUIDATION] Position liquidated at price %.2f (margin gone)",
					pu.Price,
				)
				return
			}
		}
	}
}

// Goroutine 3: Logger
// logger reads messages from events channel and prints them
func logger(ctx context.Context, events <-chan string, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			fmt.Println("[LOGGER] stopping")
			return
		case msg := <-events: // Receive message from events channel
			fmt.Println(time.Now().Format("15:04:05"), msg)
		}
	}
}

// main: wiring everything together
func main() {
	rand.Seed(time.Now().UnixNano()) // Seed random gerator with current time so we get different results each run

	ctx, cancel := context.WithCancel(context.Background())
	wg := &sync.WaitGroup{}

	// Channels for communication between goroutines
	priceChan := make(chan PriceUpdate)
	eventChan := make(chan string)

	// Define a simple long position:
	// - 100 USDT margin
	// - 5x leverage
	// - size = 1 (e.g. 1 ETH)
	// - entry price = 1000
	position := Position{
		EntryPrice: 1000.0,
		Size:       1.0,
		Leverage:   5.0,
		Margin:     100.0,
	}

	fmt.Println("Starting leverage trading simulator...")
	fmt.Printf("Entry: %.2f | Margin: %.2f | Leverage: %.1fx | Size: %.2f\n",
		position.EntryPrice, position.Margin, position.Leverage, position.Size)

	// Start goroutine 1: price feed
	wg.Add(1)
	go priceFeed(ctx, priceChan, wg)

	// Start goroutine 2: risk engine
	wg.Add(1)
	go riskEngine(ctx, priceChan, eventChan, position, wg)

	// Start goroutine 3: logger
	wg.Add(1)
	go logger(ctx, eventChan, wg)

	// Let the simulation run for 8 seconds.
	time.Sleep(8 * time.Second)

	cancel()

	// Wait until all goroutines finish
	wg.Wait()

	fmt.Println("Simulator stopped cleanly.")
}
