package main

import (
	"net/http"
	"wsgate/app"
)

func main() {
	app.InitSession()
	app.StartPool()
	app.StartMonitor()

	http.HandleFunc("/ws", app.WsHandler)
	go http.ListenAndServe(":8080", nil)

	// 阻塞等待退出信号
	app.WaitSignal()
}
