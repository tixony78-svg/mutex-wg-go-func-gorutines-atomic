package main

import (
	"context"
	"fmt"
	"ssss/miner"
	"ssss/postman"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	var coal atomic.Int64
	mtx := sync.Mutex{}
	var mails []string

	minerContext, minerCancel := context.WithCancel(context.Background())
	postmanContext, postmanCancel := context.WithCancel(context.Background())

	initTime := time.Now()

	go func() {
		time.Sleep(3 * time.Second)
		fmt.Println("---->>>>>> Рабочий день шахтеров окончен")
		minerCancel()
	}()

	go func() {
		time.Sleep(5 * time.Second)
		fmt.Println("---->>>>>> Рабочий день почтальонов окончен")
		postmanCancel()
	}()

	coalTransferPoint := miner.MinerPool(minerContext, 100)
	mailTransferPoint := postman.PostmanPool(postmanContext, 100)

	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for v := range coalTransferPoint {
			coal.Add(int64(v))
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for v := range mailTransferPoint {
			mtx.Lock()
			mails = append(mails, v)
			mtx.Unlock()
		}
	}()
	wg.Wait()

	fmt.Println("Суммарно добытый уголь: ", coal.Load())
	mtx.Lock()
	fmt.Println("Суммарно количество писем: ", len(mails))
	mtx.Unlock()

	fmt.Print("Затраченное время: ", time.Since(initTime))
}
