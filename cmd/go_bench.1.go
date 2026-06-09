package main

import (
	"flag"
	"fmt"
	"log"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

var (
	addr       = flag.String("addr", "127.0.0.1:8080", "网关地址")
	path       = flag.String("path", "/ws", "ws路径")
	connections = flag.Int("c", 1000, "总连接数")
	rate       = flag.Int("rate", 100, "每秒新建连接数")
	sendInterval = flag.Int("interval", 1000, "发送消息间隔(ms)")
	message    = flag.String("msg", `{"op":"heartbeat"}`, "发送消息内容")

	// 统计
	totalConnections int32 = 0
	successConn     int32 = 0
	failedConn      int32 = 0
)

func main() {
	flag.Parse()

	fmt.Println("===== WebSocket压测工具 =====")
	fmt.Printf("目标地址: ws://%s%s\n", *addr, *path)
	fmt.Printf("总连接数: %d\n", *connections)
	fmt.Printf("每秒新建: %d\n", *rate)
	fmt.Printf("发送间隔: %dms\n", *sendInterval)
	fmt.Println("============================")

	// 等待组
	var wg sync.WaitGroup

	// 批量创建连接
	for i := 0; i < *connections; i++ {
		wg.Add(1)
		go startClient(i)

		// 控制每秒新建连接数
		if (i+1)%*rate == 0 {
			time.Sleep(1 * time.Second)
		}
	}

	// 统计打印
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			fmt.Printf("[统计] 总创建:%d 成功:%d 失败:%d\n",
				atomic.LoadInt32(&totalConnections),
				atomic.LoadInt32(&successConn),
				atomic.LoadInt32(&failedConn))
		}
	}()

	wg.Wait()
	fmt.Println("压测结束")
}

func startClient(id int) {
	defer func() {
		atomic.AddInt32(&totalConnections, 1)
	}()

	// 连接地址
	u := url.URL{Scheme: "ws", Host: *addr, Path: *path, RawQuery: fmt.Sprintf("uid=test_%d", id)}
	conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		atomic.AddInt32(&failedConn, 1)
		log.Printf("连接失败 id=%d err=%v", id, err)
		return
	}
	defer conn.Close()

	atomic.AddInt32(&successConn, 1)

	// 心跳发送
	ticker := time.NewTicker(time.Millisecond * time.Duration(*sendInterval))
	defer ticker.Stop()

	// 读取消息（防止缓冲区阻塞）
	go func() {
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				return
			}
		}
	}()

	// 循环发送
	for range ticker.C {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(*message)); err != nil {
			log.Printf("发送消息失败 id=%d err=%v", id, err)
			break
		}
	}
}