package app

import (
	"sync/atomic"
)

const (
	ReadWorkerCount  = 100  // 读工作协程数量
	WriteWorkerCount = 100  // 写工作协程数量
	LocalChanCap     = 4096 // 单个协程本地队列容量
	SendChanCap      = 256  // 单连接发送队列容量
	BatchWriteSize   = 32   // 批量发送条数
)

// Worker 单个读工作协程结构
type Worker struct {
	ch    chan *Session
	count int32 // 当前托管连接数，原子操作
}

var (
	workers               []*Worker
	writeQueue            = make(chan *Session, 150000)
	workerShutdownCh      = make(chan struct{})
	writeWorkerShutdownCh = make(chan struct{})
	isShutdown            int32
)

// StartPool 启动读写协程池
func StartPool() {
	workers = make([]*Worker, ReadWorkerCount)
	for i := 0; i < ReadWorkerCount; i++ {
		workers[i] = &Worker{
			ch: make(chan *Session, LocalChanCap),
		}
		go readLoop(workers[i])
	}

	for i := 0; i < WriteWorkerCount; i++ {
		go writeLoop()
	}
}

// assignWorker 选出当前连接数最少的 Worker
func assignWorker() *Worker {
	minNum := int32(1 << 30)
	target := workers[0]
	for _, w := range workers {
		num := atomic.LoadInt32(&w.count)
		if num < minNum {
			minNum = num
			target = w
		}
	}
	return target
}

// BindNewSession 新连接绑定到目标协程
func BindNewSession(s *Session) {
	w := assignWorker()
	atomic.AddInt32(&w.count, 1)
	s.worker = w
	w.ch <- s
}

// UnbindSession 连接解绑，计数递减
func UnbindSession(s *Session) {
	if s.worker != nil {
		atomic.AddInt32(&s.worker.count, -1)
		s.worker = nil
	}
}

// readLoop 单个读协程主逻辑
func readLoop(w *Worker) {
	for {
		select {
		case <-workerShutdownCh:
			return
		case s, ok := <-w.ch:
			if !ok || s.IsClosed() {
				continue
			}
			s.ReadLoop()
			// 连接存活，重新放回当前协程队列
			if !s.IsClosed() && !IsShuttingDown() {
				w.ch <- s
			}
		}
	}
}

// writeLoop 写协程，批量发送消息
func writeLoop() {
	for {
		select {
		case <-writeWorkerShutdownCh:
			return
		case s, ok := <-writeQueue:
			if !ok || s.IsClosed() {
				continue
			}
			s.BatchWrite()
		}
	}
}

// IsShuttingDown 判断是否正在关闭服务
func IsShuttingDown() bool {
	return atomic.LoadInt32(&isShutdown) == 1
}
