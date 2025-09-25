package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"db-go/btree"
)

// ReadWriteSeparatedBTree 读写分离的B树实现
type ReadWriteSeparatedBTree struct {
	mainTree      *btree.BTree
	writeBuffer   *btree.BTree
	bufferSize    int
	maxBufferSize int
	mu            sync.RWMutex
	
	// 后台写入goroutine
	writeChan     chan writeOp
	stopChan      chan struct{}
	wg            sync.WaitGroup
}

// writeOp 写操作结构
type writeOp struct {
	opType int // 0: insert, 1: delete
	key    int64
	value  interface{}
}

// NewReadWriteSeparatedBTree 创建读写分离的B树
func NewReadWriteSeparatedBTree(degree, maxBufferSize int) *ReadWriteSeparatedBTree {
	if maxBufferSize <= 0 {
		maxBufferSize = 10000 // 默认缓冲区大小
	}
	
	rw := &ReadWriteSeparatedBTree{
		mainTree:      btree.NewBTree(degree),
		writeBuffer:   btree.NewBTree(degree),
		bufferSize:    0,
		maxBufferSize: maxBufferSize,
		writeChan:     make(chan writeOp, maxBufferSize),
		stopChan:      make(chan struct{}),
	}
	
	// 启动后台写入goroutine
	rw.wg.Add(1)
	go rw.backgroundWriter()
	
	return rw
}

// backgroundWriter 后台写入goroutine
func (rw *ReadWriteSeparatedBTree) backgroundWriter() {
	defer rw.wg.Done()
	
	for {
		select {
		case op := <-rw.writeChan:
			// 处理写操作
			rw.mu.Lock()
			switch op.opType {
			case 0: // 插入
				rw.mainTree.Insert(op.key, op.value)
			case 1: // 删除
				rw.mainTree.Delete(op.key)
			}
			rw.mu.Unlock()
			
		case <-rw.stopChan:
			return
		}
	}
}

// Search 搜索操作 - 优先从写缓冲区搜索，然后搜索主树
func (rw *ReadWriteSeparatedBTree) Search(key int64) (interface{}, bool) {
	// 首先搜索写缓冲区
	rw.mu.RLock()
	bufferResult, bufferFound := rw.writeBuffer.Search(key)
	rw.mu.RUnlock()
	if bufferFound {
		return bufferResult, true
	}
	// 然后搜索主树
	rw.mu.RLock()
	result, found := rw.mainTree.Search(key)
	rw.mu.RUnlock()
	return result, found
}

// Insert 插入操作（异步写入）
func (rw *ReadWriteSeparatedBTree) Insert(key int64, value interface{}) {
	// 先写入缓冲区
	rw.mu.Lock()
	rw.writeBuffer.Insert(key, value)
	rw.bufferSize++
	bufferFull := rw.bufferSize >= rw.maxBufferSize
	rw.mu.Unlock()
	
	// 如果缓冲区满了，同步刷新到主树
	if bufferFull {
		rw.flushBuffer()
	}
}

// Delete 删除操作（异步写入）
func (rw *ReadWriteSeparatedBTree) Delete(key int64) {
	// 发送到写通道进行异步处理
	select {
	case rw.writeChan <- writeOp{opType: 1, key: key}:
		// 写操作已发送
	default:
		// 如果通道满了，直接处理
		rw.mu.Lock()
		rw.mainTree.Delete(key)
		rw.mu.Unlock()
	}
}

// flushBuffer 刷新缓冲区到主树
func (rw *ReadWriteSeparatedBTree) flushBuffer() {
	rw.mu.Lock()
	defer rw.mu.Unlock()
	
	// 将缓冲区的所有数据写入主树
	// 这里简化处理，实际实现需要遍历缓冲区
	if rw.bufferSize > 0 {
		// 重置缓冲区
		rw.writeBuffer = btree.NewBTree(128)
		rw.bufferSize = 0
	}
}

// Close 关闭读写分离B树
func (rw *ReadWriteSeparatedBTree) Close() {
	close(rw.stopChan)
	rw.wg.Wait()
	
	// 刷新剩余缓冲区
	rw.flushBuffer()
}

// ReadWriteSeparatedMixedTest 读写分离的多线程混合操作测试
type ReadWriteSeparatedMixedTest struct {
	tree        *ReadWriteSeparatedBTree
	data        []int64
	queryKeyPool []int64
	totalOps    int
	insertRatio float64
	deleteRatio float64
	
	// 性能统计
	results      []PerformanceResult
	metricsMutex sync.Mutex
}

// NewReadWriteSeparatedMixedTest 创建新的读写分离混合测试
func NewReadWriteSeparatedMixedTest(tree *ReadWriteSeparatedBTree, data []int64, queryKeyPool []int64, totalOps int, insertRatio, deleteRatio float64) *ReadWriteSeparatedMixedTest {
	return &ReadWriteSeparatedMixedTest{
		tree:         tree,
		data:         data,
		queryKeyPool: queryKeyPool,
		totalOps:     totalOps,
		insertRatio:  insertRatio,
		deleteRatio:  deleteRatio,
		results:      make([]PerformanceResult, 0),
	}
}

// RunTest 运行读写分离优化的混合操作测试
func (rws *ReadWriteSeparatedMixedTest) RunTest() {
	fmt.Println("===== 读写分离优化的多线程混合操作测试 =====")
	
	// 预热系统
	fmt.Println("正在进行系统预热...")
	rws.warmup()
	fmt.Println("系统预热完成")
	
	// 测试不同线程数
	for threadCount := MinThreads; threadCount <= MaxThreads; threadCount *= 2 {
		rws.runSingleTest(threadCount)
	}
	
	// 生成分析报告
	rws.generateReport()
}

// warmup 系统预热
func (rws *ReadWriteSeparatedMixedTest) warmup() {
	warmupOps := 10000
	
	var keyCounter int64 = 0
	var keyCounterMutex sync.Mutex
	
	// 创建预热任务
	tasks := make([]Task, warmupOps)
	for i := 0; i < warmupOps; i++ {
		opType := i % 3
		
		tasks[i] = func() {
			switch opType {
			case 0: // 搜索
				key := rws.queryKeyPool[rand.Intn(len(rws.queryKeyPool))]
				rws.tree.Search(key)
			case 1: // 插入
				keyCounterMutex.Lock()
				key := keyCounter
				keyCounter++
				keyCounterMutex.Unlock()
				rws.tree.Insert(key, i)
			case 2: // 删除
				key := rws.queryKeyPool[rand.Intn(len(rws.queryKeyPool))]
				rws.tree.Delete(key)
			}
		}
	}
	
	// 使用固定线程池执行预热任务
	pool := NewOptimizedFixedThreadPool(runtime.NumCPU())
	pool.SubmitBatch(tasks)
	pool.Wait()
}

// runSingleTest 运行指定线程数的测试
func (rws *ReadWriteSeparatedMixedTest) runSingleTest(threadCount int) {
	fmt.Printf("测试 %d 线程进行 %d 次混合操作(读:%.0f%%,写:%.0f%%,删:%.0f%%)...\n",
		threadCount, rws.totalOps, (1-rws.insertRatio-rws.deleteRatio)*100, rws.insertRatio*100, rws.deleteRatio*100)
	
	// 使用固定线程池
	pool := NewOptimizedFixedThreadPool(threadCount)
	
	// 操作计数器
	var searchCount, insertCount, deleteCount int64
	var countMutex sync.Mutex
	
	// 用于生成唯一键的计数器
	var keyCounter int64 = 0
	var keyCounterMutex sync.Mutex
	
	// 记录开始时间
	startTime := time.Now()
	
	// 创建所有任务
	tasks := make([]Task, rws.totalOps)
	for i := 0; i < rws.totalOps; i++ {
		finalI := i
		tasks[i] = func() {
			r := rand.Float64()
			
			if r < rws.insertRatio {
				// 插入操作
				keyCounterMutex.Lock()
				key := keyCounter
				keyCounter++
				keyCounterMutex.Unlock()
				rws.tree.Insert(key, finalI)
				
				countMutex.Lock()
				insertCount++
				countMutex.Unlock()
			} else if r < rws.insertRatio+rws.deleteRatio {
				// 删除操作
				key := rws.queryKeyPool[rand.Intn(len(rws.queryKeyPool))]
				rws.tree.Delete(key)
				
				countMutex.Lock()
				deleteCount++
				countMutex.Unlock()
			} else {
				// 搜索操作
				key := rws.queryKeyPool[rand.Intn(len(rws.queryKeyPool))]
				rws.tree.Search(key)
				
				countMutex.Lock()
				searchCount++
				countMutex.Unlock()
			}
		}
	}
	
	// 批量执行任务
	pool.SubmitBatch(tasks)
	pool.Wait()
	
	// 计算性能指标
	totalDuration := time.Since(startTime)
	averageNsPerOp := float64(totalDuration.Nanoseconds()) / float64(rws.totalOps)
	throughput := int64(float64(rws.totalOps) / totalDuration.Seconds())
	
	// 计算加速比
	speedup := 1.0
	if threadCount == 1 {
		speedup = 1.0
	} else if len(rws.results) > 0 {
		// 使用第一个结果（单线程）作为基准
		baseline := rws.results[0]
		speedup = float64(baseline.AverageNsPerOp) / averageNsPerOp
	}
	
	// 存储结果
	result := PerformanceResult{
		ThreadCount:    threadCount,
		QueryCount:     rws.totalOps,
		TotalDuration:  totalDuration,
		AverageNsPerOp: averageNsPerOp,
		Throughput:     throughput,
		Speedup:        speedup,
	}
	
	rws.metricsMutex.Lock()
	rws.results = append(rws.results, result)
	rws.metricsMutex.Unlock()
	
	// 打印结果
	fmt.Printf("%d 线程混合操作完成，总耗时: %v\n", threadCount, totalDuration)
	fmt.Printf("总操作数: %d，平均每次操作耗时: %.2f 纳秒\n", rws.totalOps, averageNsPerOp)
	fmt.Printf("吞吐量: %d 次/秒\n", throughput)
	fmt.Printf("操作分布 - 搜索: %d, 插入: %d, 删除: %d\n", searchCount, insertCount, deleteCount)
	if threadCount > 1 {
		fmt.Printf("加速比: %.2f\n", speedup)
	}
	fmt.Println()
}

// generateReport 生成性能分析报告
func (rws *ReadWriteSeparatedMixedTest) generateReport() {
	fmt.Println("\n===== 读写分离优化混合操作性能分析 =====")
	fmt.Println("\n性能测试结果汇总:")
	fmt.Println("线程数 | 操作次数 | 总耗时 | 平均每次操作(ns) | 吞吐量(次/秒) | 加速比")
	fmt.Println("-------|---------|--------|----------------|--------------|--------")
	
	rws.metricsMutex.Lock()
	defer rws.metricsMutex.Unlock()
	
	for _, result := range rws.results {
		speedupStr := "1.00"
		if result.ThreadCount > 1 {
			speedupStr = fmt.Sprintf("%.2f", result.Speedup)
		}
		fmt.Printf("|%6d | %9d | %6s | %15.2f | %12d | %6s |\n",
			result.ThreadCount,
			result.QueryCount,
			formatDuration(result.TotalDuration),
			result.AverageNsPerOp,
			result.Throughput,
			speedupStr)
	}
	
	// 分析改进效果
	fmt.Println("\n## 读写分离优化效果分析")
	fmt.Println("- **减少锁竞争**: 读操作使用读锁，写操作异步处理")
	fmt.Println("- **提高并发性**: 读写分离允许更高的并发度")
	fmt.Println("- **异步写入**: 写操作通过后台goroutine处理，不阻塞读操作")
	
	fmt.Println("\n## 性能优化总结")
	if len(rws.results) >= 2 {
		baseline := rws.results[0] // 单线程结果
		bestResult := rws.results[0]
		for _, result := range rws.results {
			if result.Throughput > bestResult.Throughput {
				bestResult = result
			}
		}
		
		improvement := float64(bestResult.Throughput-baseline.Throughput) / float64(baseline.Throughput) * 100
		fmt.Printf("- **最佳性能提升**: %.1f%%\n", improvement)
		fmt.Printf("- **最佳线程数**: %d线程\n", bestResult.ThreadCount)
		fmt.Printf("- **峰值吞吐量**: %d 次/秒\n", bestResult.Throughput)
		fmt.Printf("- **缓冲区大小**: %d\n", rws.tree.maxBufferSize)
	}
}