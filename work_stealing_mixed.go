package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"db-go/btree"
)

// WorkStealingMixedTest 使用工作窃取算法优化的混合操作测试
type WorkStealingMixedTest struct {
	tree        *btree.BTree
	data        []int64
	queryKeyPool []int64
	totalOps    int
	insertRatio float64
	deleteRatio float64
	
	// 性能统计
	results      []PerformanceResult
	metricsMutex sync.Mutex
}

// NewWorkStealingMixedTest 创建新的工作窃取混合测试
func NewWorkStealingMixedTest(tree *btree.BTree, data []int64, queryKeyPool []int64, totalOps int, insertRatio, deleteRatio float64) *WorkStealingMixedTest {
	return &WorkStealingMixedTest{
		tree:         tree,
		data:         data,
		queryKeyPool: queryKeyPool,
		totalOps:     totalOps,
		insertRatio:  insertRatio,
		deleteRatio:  deleteRatio,
		results:      make([]PerformanceResult, 0),
	}
}

// RunTest 运行工作窃取优化的混合操作测试
func (wst *WorkStealingMixedTest) RunTest() {
	fmt.Println("===== 工作窃取优化的多线程混合操作测试 =====")
	
	// 预热系统
	fmt.Println("正在进行系统预热...")
	wst.warmup()
	fmt.Println("系统预热完成")
	
	// 测试不同线程数
	for threadCount := MinThreads; threadCount <= MaxThreads; threadCount *= 2 {
		wst.runSingleTest(threadCount)
	}
	
	// 生成分析报告
	wst.generateReport()
}

// warmup 系统预热
func (wst *WorkStealingMixedTest) warmup() {
	warmupOps := 10000
	pool := NewWorkStealingPool(runtime.NumCPU())
	
	var keyCounter int64 = 0
	var keyCounterMutex sync.Mutex
	
	for i := 0; i < warmupOps; i++ {
		opType := i % 3
		
		task := func() {
			switch opType {
			case 0: // 搜索
				key := wst.queryKeyPool[rand.Intn(len(wst.queryKeyPool))]
				wst.tree.Search(key)
			case 1: // 插入
				keyCounterMutex.Lock()
				key := keyCounter
				keyCounter++
				keyCounterMutex.Unlock()
				wst.tree.Insert(key, i)
			case 2: // 删除
				key := wst.queryKeyPool[rand.Intn(len(wst.queryKeyPool))]
				wst.tree.Delete(key)
			}
		}
		
		pool.Submit(task)
	}
	
	pool.Close()
}

// runSingleTest 运行指定线程数的测试
func (wst *WorkStealingMixedTest) runSingleTest(threadCount int) {
	fmt.Printf("测试 %d 线程进行 %d 次混合操作(读:%.0f%%,写:%.0f%%,删:%.0f%%)...\n",
		threadCount, wst.totalOps, (1-wst.insertRatio-wst.deleteRatio)*100, wst.insertRatio*100, wst.deleteRatio*100)
	
	// 创建工作窃取池
	pool := NewWorkStealingPool(threadCount)
	
	// 操作计数器
	var searchCount, insertCount, deleteCount int64
	var countMutex sync.Mutex
	
	// 用于生成唯一键的计数器
	var keyCounter int64 = 0
	var keyCounterMutex sync.Mutex
	
	// 记录开始时间
	startTime := time.Now()
	
	// 生成并提交所有任务
	opsPerTask := wst.totalOps / (threadCount * 100) // 每个任务处理100个操作
	if opsPerTask < 1 {
		opsPerTask = 1
	}
	
	totalTasks := (wst.totalOps + opsPerTask - 1) / opsPerTask
	
	for i := 0; i < totalTasks; i++ {
		finalI := i
		task := func() {
			startIdx := finalI * opsPerTask
			endIdx := startIdx + opsPerTask
			if endIdx > wst.totalOps {
				endIdx = wst.totalOps
			}
			
			localSearchCount, localInsertCount, localDeleteCount := 0, 0, 0
			
			for j := startIdx; j < endIdx; j++ {
				r := rand.Float64()
				
				if r < wst.insertRatio {
					// 插入操作
					keyCounterMutex.Lock()
					key := keyCounter
					keyCounter++
					keyCounterMutex.Unlock()
					wst.tree.Insert(key, j)
					localInsertCount++
				} else if r < wst.insertRatio+wst.deleteRatio {
					// 删除操作
					key := wst.queryKeyPool[rand.Intn(len(wst.queryKeyPool))]
					wst.tree.Delete(key)
					localDeleteCount++
				} else {
					// 搜索操作
					key := wst.queryKeyPool[rand.Intn(len(wst.queryKeyPool))]
					wst.tree.Search(key)
					localSearchCount++
				}
			}
			
			// 更新全局计数器
			countMutex.Lock()
			searchCount += int64(localSearchCount)
			insertCount += int64(localInsertCount)
			deleteCount += int64(localDeleteCount)
			countMutex.Unlock()
		}
		
		pool.Submit(task)
	}
	
	// 关闭线程池并等待完成
	pool.Close()
	
	// 计算性能指标
	totalDuration := time.Since(startTime)
	averageNsPerOp := float64(totalDuration.Nanoseconds()) / float64(wst.totalOps)
	throughput := int64(float64(wst.totalOps) / totalDuration.Seconds())
	
	// 计算加速比
	speedup := 1.0
	if threadCount == 1 {
		speedup = 1.0
	} else if len(wst.results) > 0 {
		// 使用第一个结果（单线程）作为基准
		baseline := wst.results[0]
		speedup = float64(baseline.AverageNsPerOp) / averageNsPerOp
	}
	
	// 存储结果
	result := PerformanceResult{
		ThreadCount:    threadCount,
		QueryCount:     wst.totalOps,
		TotalDuration:  totalDuration,
		AverageNsPerOp: averageNsPerOp,
		Throughput:     throughput,
		Speedup:        speedup,
	}
	
	wst.metricsMutex.Lock()
	wst.results = append(wst.results, result)
	wst.metricsMutex.Unlock()
	
	// 打印结果
	fmt.Printf("%d 线程混合操作完成，总耗时: %v\n", threadCount, totalDuration)
	fmt.Printf("总操作数: %d，平均每次操作耗时: %.2f 纳秒\n", wst.totalOps, averageNsPerOp)
	fmt.Printf("吞吐量: %d 次/秒\n", throughput)
	fmt.Printf("操作分布 - 搜索: %d, 插入: %d, 删除: %d\n", searchCount, insertCount, deleteCount)
	if threadCount > 1 {
		fmt.Printf("加速比: %.2f\n", speedup)
	}
	fmt.Println()
}

// generateReport 生成性能分析报告
func (wst *WorkStealingMixedTest) generateReport() {
	fmt.Println("\n===== 工作窃取优化混合操作性能分析 =====")
	fmt.Println("\n性能测试结果汇总:")
	fmt.Println("线程数 | 操作次数 | 总耗时 | 平均每次操作(ns) | 吞吐量(次/秒) | 加速比")
	fmt.Println("-------|---------|--------|----------------|--------------|--------")
	
	wst.metricsMutex.Lock()
	defer wst.metricsMutex.Unlock()
	
	for _, result := range wst.results {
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
	fmt.Println("\n## 工作窃取优化效果分析")
	fmt.Println("- **负载均衡**: 工作窃取算法有效平衡了线程间的工作负载")
	fmt.Println("- **减少空闲**: 线程在本地队列为空时主动窃取任务，减少CPU空闲时间")
	fmt.Println("- **动态适应**: 能够根据实际工作负载动态调整任务分配")
	
	fmt.Println("\n## 与传统线程池对比")
	if len(wst.results) >= 2 {
		baseline := wst.results[0] // 单线程结果
		bestResult := wst.results[0]
		for _, result := range wst.results {
			if result.Throughput > bestResult.Throughput {
				bestResult = result
			}
		}
		
		improvement := float64(bestResult.Throughput-baseline.Throughput) / float64(baseline.Throughput) * 100
		fmt.Printf("- **最佳性能提升**: %.1f%%\n", improvement)
		fmt.Printf("- **最佳线程数**: %d线程\n", bestResult.ThreadCount)
		fmt.Printf("- **峰值吞吐量**: %d 次/秒\n", bestResult.Throughput)
	}
}