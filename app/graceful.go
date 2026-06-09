package app

import (
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
)

// WaitSignal 监听退出信号
func WaitSignal() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	GracefulShutdown()
}

// GracefulShutdown 优雅关闭服务
func GracefulShutdown() {
	atomic.StoreInt32(&isShutdown, 1)

	// 关闭队列与协程
	close(workerShutdownCh)
	close(writeWorkerShutdownCh)
	for _, w := range workers {
		close(w.ch)
	}
	close(writeQueue)

	// 关闭所有连接
	sessMu.Lock()
	for _, s := range sessions {
		s.Close()
	}
	sessions = nil
	sessMu.Unlock()
}