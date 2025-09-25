package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"db-go/btree"
)

// OptimizedFixedThreadPool 优化的固定线程池，避免工作窃取的复杂开销
type OptimizedFixedThreadPool struct {
	workers   int
	taskQueue chan Task
	wg        sync.WaitGroup
}

// NewOptimizedFixedThreadPool 创建优化的固定线程池
func NewOptimizedFixedThreadPool(workers int) *OptimizedFixedThreadPool {
	if workers <= 0 {
		workers = runtime.NumCPU()
	}
	
	return &OptimizedFixedThreadPool{
		workers:   workers,
		taskQueue: make(chan Task, workers*100), // 足够大的缓冲区
	}
}

// SubmitBatch 批量提交任务，避免细粒度任务分割
func (p *OptimizedFixedThreadPool) SubmitBatch(tasks []Task) {
	batchSize := len(tasks) / p.workers
	if batchSize < 5000 { // 确保最小批处理大小
		batchSize = 5000
	}
	
	// 将任务分成批次，每个工作线程处理一个批次
	for i := 0; i < len(tasks); i += batchSize {
		end := i + batchSize
		if end > len(tasks) {
			end = len(tasks)
		}
		
		batch := tasks[i:end]
		p.wg.Add(1)
		
		// 直接启动goroutine处理批次，避免复杂的调度开销
		go func(batch []Task) {
			defer p.wg.Done()
			for _, task := range batch {
				task()
			}
		}(batch)
	}
}

// Submit 提交单个任务（兼容原有接口）
func (p *OptimizedFixedThreadPool) Submit(task Task) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		task()
	}()
}

// Wait 等待所有任务完成
func (p *OptimizedFixedThreadPool) Wait() {
	p.wg.Wait()
}

// SimpleFixedMixedTest 使用简单固定线程池的混合操作测试
type SimpleFixedMixedTest struct {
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

// NewSimpleFixedMixedTest 创建新的简单固定线程池混合测试
func NewSimpleFixedMixedTest(tree *btree.BTree, data []int64, queryKeyPool []int64, totalOps int, insertRatio, deleteRatio float64) *SimpleFixedMixedTest {
	return &SimpleFixedMixedTest{
		tree:         tree,
		data:         data,
		queryKeyPool: queryKeyPool,
		totalOps:     totalOps,
		insertRatio:  insertRatio,
		deleteRatio:  deleteRatio,
		results:      make([]PerformanceResult, 0),
	}
}

// RunTest 运行简单固定线程池优化的混合操作测试
func (sft *SimpleFixedMixedTest) RunTest() {
	fmt.Println("===== 简单固定线程池优化的多线程混合操作测试 =====")
	
	// 预热系统
	fmt.Println("正在进行系统预热...")
	sft.warmup()
	fmt.Println("系统预热完成")
	
	// 测试不同线程数
	for threadCount := MinThreads; threadCount <= MaxThreads; threadCount *= 2 {
		sft.runSingleTest(threadCount)
	}
	
	// 生成分析报告
	sft.generateReport()
}

// warmup 系统预热
func (sft *SimpleFixedMixedTest) warmup() {
	warmupOps := 10000
	pool := NewOptimizedFixedThreadPool(runtime.NumCPU())
	
	var keyCounter int64 = 0
	var keyCounterMutex sync.Mutex
	
	// 创建预热任务
	tasks := make([]Task, warmupOps)
	for i := 0; i < warmupOps; i++ {
		opType := i % 3
		
		tasks[i] = func() {
			switch opType {
			case 0: // 搜索
				key := sft.queryKeyPool[rand.Intn(len(sft.queryKeyPool))]
				sft.tree.Search(key)
			case 1: // 插入
				keyCounterMutex.Lock()
				key := keyCounter
				keyCounter++
				keyCounterMutex.Unlock()
				sft.tree.Insert(key, i)
			case 2: // 删除
				key := sft.queryKeyPool[rand.Intn(len(sft.queryKeyPool))]
				sft.tree.Delete(key)
			}
		}
	}
	
	// 批量执行预热任务
	pool.SubmitBatch(tasks)
	pool.Wait()
}

// runSingleTest 运行指定线程数的测试
func (sft *SimpleFixedMixedTest) runSingleTest(threadCount int) {
	fmt.Printf("测试 %d 线程进行 %d 次混合操作(读:%.0f%%,写:%.0f%%,删:%.0f%%)...\n",
		threadCount, sft.totalOps, (1-sft.insertRatio-sft.deleteRatio)*100, sft.insertRatio*100, sft.deleteRatio*100)
	
	// 创建优化的固定线程池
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
	tasks := make([]Task, sft.totalOps)
	for i := 0; i < sft.totalOps; i++ {
		finalI := i
		tasks[i] = func() {
			r := rand.Float64()
			
			if r < sft.insertRatio {
				// 插入操作
				keyCounterMutex.Lock()
				key := keyCounter
				keyCounter++
				keyCounterMutex.Unlock()
				sft.tree.Insert(key, finalI)
				
				countMutex.Lock()
				insertCount++
				countMutex.Unlock()
			} else if r < sft.insertRatio+sft.deleteRatio {
				// 删除操作
				key := sft.queryKeyPool[rand.Intn(len(sft.queryKeyPool))]
				sft.tree.Delete(key)
				
				countMutex.Lock()
				deleteCount++
				countMutex.Unlock()
			} else {
				// 搜索操作
				key := sft.queryKeyPool[rand.Intn(len(sft.queryKeyPool))]
				sft.tree.Search(key)
				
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
	averageNsPerOp := float64(totalDuration.Nanoseconds()) / float64(sft.totalOps)
	throughput := int64(float64(sft.totalOps) / totalDuration.Seconds())
	
	// 计算加速比
	speedup := 1.0
	if threadCount == 1 {
		speedup = 1.0
	} else if len(sft.results) > 0 {
		// 使用第一个结果（单线程）作为基准
		baseline := sft.results[0]
		speedup = float64(baseline.AverageNsPerOp) / averageNsPerOp
	}
	
	// 存储结果
	result := PerformanceResult{
		ThreadCount:    threadCount,
		QueryCount:     sft.totalOps,
		TotalDuration:  totalDuration,
		AverageNsPerOp: averageNsPerOp,
		Throughput:     throughput,
		Speedup:        speedup,
	}
	
	sft.metricsMutex.Lock()
	sft.results = append(sft.results, result)
	sft.metricsMutex.Unlock()
	
	// 打印结果
	fmt.Printf("%d 线程混合操作完成，总耗时: %v\n", threadCount, totalDuration)
	fmt.Printf("总操作数: %d，平均每次操作耗时: %.2f 纳秒\n", sft.totalOps, averageNsPerOp)
	fmt.Printf("吞吐量: %d 次/秒\n", throughput)
	fmt.Printf("操作分布 - 搜索: %d, 插入: %d, 删除: %d\n", searchCount, insertCount, deleteCount)
	if threadCount > 1 {
		fmt.Printf("加速比: %.2f\n", speedup)
	}
	fmt.Println()
}

// generateReport 生成性能分析报告
func (sft *SimpleFixedMixedTest) generateReport() {
	fmt.Println("\n===== 简单固定线程池优化混合操作性能分析 =====")
	fmt.Println("\n性能测试结果汇总:")
	fmt.Println("线程数 | 操作次数 | 总耗时 | 平均每次操作(ns) | 吞吐量(次/秒) | 加速比")
	fmt.Println("-------|---------|--------|----------------|--------------|--------")
	
	sft.metricsMutex.Lock()
	defer sft.metricsMutex.Unlock()
	
	for _, result := range sft.results {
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
	fmt.Println("\n## 简单固定线程池优化效果分析")
	fmt.Println("- **消除复杂开销**: 去除了工作窃取的任务调度、通道操作等复杂开销")
	fmt.Println("- **批量执行**: 大粒度批处理提高了缓存局部性和执行效率")
	fmt.Println("- **简化架构**: 减少了goroutine数量和调度复杂度")
	
	fmt.Println("\n## 性能优化总结")
	if len(sft.results) >= 2 {
		baseline := sft.results[0] // 单线程结果
		bestResult := sft.results[0]
		for _, result := range sft.results {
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