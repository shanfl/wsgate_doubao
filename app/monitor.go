package app

import (
	"fmt"
	"sync/atomic"
	"time"
)

// StartMonitor 每秒打印各协程连接数
func StartMonitor() {
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if IsShuttingDown() {
				return
			}
			fmt.Println("---------------- 各协程连接数 ---------------")
			total := 0
			for idx, w := range workers {
				cnt := atomic.LoadInt32(&w.count)
				total += int(cnt)
				fmt.Printf("W%02d: %-4d ", idx, cnt)
				if (idx+1)%20 == 0 {
					fmt.Println()
				}
			}
			fmt.Printf("\n当前总连接数: %d\n\n", total)
		}
	}()
}