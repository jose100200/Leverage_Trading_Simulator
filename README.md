# Leverage Trading Simulator (Go)

A small Go program that simulates a **leveraged crypto trade**, tracks real-time PnL and equity, and stops if liquidation occurs.

It showcases **Go concurrency fundamentals** using:

- 3 goroutines  
- 2 channels  
- context-based shutdown  
- simple trading logic (PnL, margin, liquidation)

---

### ✔️ Real‑time price streaming  
A background goroutine generates price updates using a small random‑walk model.

### ✔️ Leverage, PnL, and equity simulation  
The program calculates unrealized PnL and equity on each price tick.

### ✔️ Liquidation logic  
If the margin is fully lost, the risk engine detects liquidation and stops the simulation.

---

## Run

```bash
go run main.go
```
