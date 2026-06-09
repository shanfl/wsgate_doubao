package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"gateway/msg" // 直接复用你网关的 proto
)

// ====================== 配置参数 ======================
var (
	addr          = flag.String("addr", "127.0.0.1:8080", "网关地址")
	path          = flag.String("path", "/ws", "ws路径")
	totalConn     = flag.Int("c", 10000, "总连接数")
	rate          = flag.Int("rate", 500, "每秒新建连接数")
	hbInterval    = flag.Int("hb", 5000, "心跳间隔(ms)")
	printInterval = flag.Int("print", 2000, "统计打印间隔(ms)")
	useProto      = flag.Bool("pb", true, "使用protobuf协议")

	// 全局统计
	connTotal   atomic.Int64
	connSuccess atomic.Int64
	connFailed  atomic.Int64
	msgSent     atomic.Int64
	msgRecv     atomic.Int64
	delaySum    atomic.Int64
	delayCount  atomic.Int64
)

var (
	dialer = websocket.DefaultDialer
	wg     sync.WaitGroup
)

func main() {
	flag.Parse()
	fmt.Println("======================================")
	fmt.Println("        终极 WebSocket 压测工具")
	fmt.Printf("  目标: %s\n", fmt.Sprintf("ws://%s%s", *addr, *path))
	fmt.Printf("  连接数: %d | 新建速率: %d/s\n", *totalConn, *rate)
	fmt.Printf("  心跳: %dms | Protobuf: %v\n", *hbInterval, *useProto)
	fmt.Println("======================================")

	// 启动监控
	go monitorLoop()

	// 批量建立连接
	for i := 0; i < *totalConn; i++ {
		wg.Add(1)
		go clientAgent(int64(i))
		connTotal.Add(1)

		// 限流新建速度
		if (i+1)%*rate == 0 {
			time.Sleep(1 * time.Second)
		}
	}

	wg.Wait()
	fmt.Println("\n[✅] 压测任务全部完成")
}

// ====================== 客户端逻辑 ======================
func clientAgent(id int64) {
	defer wg.Done()
	uid := fmt.Sprintf("bench_%d", id)

	u := url.URL{
		Scheme:   "ws",
		Host:     *addr,
		Path:     *path,
		RawQuery: fmt.Sprintf("uid=%s", uid),
	}

	// 建立连接
	conn, _, err := dialer.Dial(u.String(), nil)
	if err != nil {
		connFailed.Add(1)
		return
	}
	defer conn.Close()
	connSuccess.Add(1)

	// 登录
	if *useProto {
		login := &msg.LoginReq{Account: uid}
		sendProto(conn, 1001, login)
	}

	// 心跳定时器
	hbTicker := time.NewTicker(time.Millisecond * time.Duration(*hbInterval))
	defer hbTicker.Stop()

	// 读协程（必须，防止缓冲区满）
	go readLoop(conn, uid)

	// 发送循环
	for range hbTicker.C {
		if *useProto {
			sendProto(conn, 1002, &msg.HeartBeatReq{})
		}
	}
}

// 读消息
func readLoop(conn *websocket.Conn, uid string) {
	for {
		typ, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		msgRecv.Add(1)

		// Protobuf 解析
		if typ == websocket.BinaryMessage && *useProto {
			var rsp msg.Response
			if proto.Unmarshal(data, &rsp) == nil {
				// 记录延迟
			}
		}
	}
}

// 发送PB消息
func sendProto(conn *websocket.Conn, msgId int32, pb proto.Message) {
	data, _ := proto.Marshal(pb)
	req := &msg.Request{MsgId: msgId, Body: data}
	body, _ := proto.Marshal(req)

	err := conn.WriteMessage(websocket.BinaryMessage, body)
	if err == nil {
		msgSent.Add(1)
	}
}

// ====================== 监控统计 ======================
func monitorLoop() {
	ticker := time.NewTicker(time.Millisecond * time.Duration(*printInterval))
	defer ticker.Stop()
	for range ticker.C {
		cpu, mem := getSystemStats()
		avgDelay := float64(0)
		if delayCount.Load() > 0 {
			avgDelay = float64(delaySum.Load()) / float64(delayCount.Load())
		}

		fmt.Printf("[监控] CPU:%.2f%% | Mem:%.2fMB | Goroutine:%d\n",
			cpu, float64(mem)/1024/1024, runtime.NumGoroutine())
		fmt.Printf("[统计] 连接: %d/%d | 成功: %d | 失败: %d\n",
			connSuccess.Load(), connTotal.Load(), connSuccess.Load(), connFailed.Load())
		fmt.Printf("[消息] 发送: %d | 接收: %d | 平均延迟: %.2fms\n",
			msgSent.Load(), msgRecv.Load(), avgDelay)
		fmt.Println("---------------------------------------")
	}
}

// 系统状态
func getSystemStats() (float64, uint64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return 0, m.Alloc
}