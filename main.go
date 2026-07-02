package main

import (
	"context"
	"fmt"
	"time"
	"wms/wms"
)

func main() {
	fmt.Println("=== WMS Generic Demo ===")

	client := wms.NewWmsClient(wms.WithLogger(wms.DefaultLogger))

	// Register two pools – caller decides names, counts, and queue sizes.
	client.AddPool(wms.PoolConfig{
		Name:           "can-data",
		PollerCount:    1, // one sequential poller for CAN tasks
		SubWorkerCount: 5, // each task is fanned out to 5 goroutines
		QueueSize:      20,
	})
	client.AddPool(wms.PoolConfig{
		Name:           "non-can-data",
		PollerCount:    1,
		SubWorkerCount: 5,
		QueueSize:      20,
	})

	client.Start()

	// Helper: simulates work inside a sub-worker.
	makeHandler := func(label string, steps int) wms.HandlerFunc {
		return func(ctx context.Context, idx, total int) error {
			for step := 0; step < steps; step++ {
				select {
				case <-ctx.Done():
					fmt.Printf("  [%s][worker %d/%d] cancelled at step %d\n", label, idx, total, step+1)
					return ctx.Err()
				default:
				}
				fmt.Printf("  [%s][worker %d/%d] step %d/%d\n", label, idx, total, step+1, steps)
				time.Sleep(8 * time.Millisecond)
			}
			return nil
		}
	}

	// Submit CAN DATA tasks
	for i := 1; i <= 3; i++ {
		client.Submit(&wms.Task{
			ID:      i,
			Pool:    "can-data",
			Handler: makeHandler(fmt.Sprintf("CAN-task-%d", i), 4),
		})
	}

	// Submit non-CAN DATA tasks
	for i := 10; i <= 12; i++ {
		client.Submit(&wms.Task{
			ID:      i,
			Pool:    "non-can-data",
			Handler: makeHandler(fmt.Sprintf("NonCAN-task-%d", i), 4),
		})
	}

	// Cancel task 2 (CAN) – may be queued or running
	time.Sleep(10 * time.Millisecond)
	fmt.Println(">>> cancelling task 2 (CAN)")
	client.CancelTask(2)

	// Cancel task 11 (non-CAN) – likely running
	time.Sleep(10 * time.Millisecond)
	fmt.Println(">>> cancelling task 11 (non-CAN)")
	client.CancelTask(11)

	time.Sleep(300 * time.Millisecond)
	client.Stop()
	fmt.Println("=== done ===")
}
