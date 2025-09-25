package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"

	"db-go/btree"
)

// DataPartition 数据分区结构
type DataPartition struct {
	startKey int64
	endKey   int64
	tree     *btree.BTree
	mu       sync.RWMutex
}

// PartitionedBTree 分区B树实现
type PartitionedBTree struct {
	partitions []*DataPartition
	partitionCount int
}

// NewPartitionedBTree 创建分区B树
func NewPartitionedBTree(partitionCount int) *PartitionedBTree {
	if partitionCount <= 0 {
		partitionCount = runtime.NumCPU()
	}
	
	pb := &PartitionedBTree{
		partitions: make([]*DataPartition, partitionCount),
		partitionCount: partitionCount,
	}
	
	// 初始化分区
	for i := 0; i < partitionCount; i++ {
		pb.partitions[i] = &DataPartition{
			startKey: int64(i) * (1 << 32) / int64(partitionCount),
			endKey:   int64(i+1) * (1 << 32) / int64(partitionCount),
			tree:     btree.NewBTree(128),
		}
	}
	
	return pb
}

// getPartition 根据键获取对应分区
func (pb *PartitionedBTree) getPartition(key int64) *DataPartition {
	// 简单的分区策略：基于键的哈希
	partitionIndex := key % int64(pb.partitionCount)
	if partitionIndex < 0 {
		partitionIndex = -partitionIndex
	}
	return pb.partitions[partitionIndex]
}

// Search 搜索操作
func (pb *PartitionedBTree) Search(key int64) (interface{}, bool) {
	partition := pb.getPartition(key)
	partition.mu.RLock()
	defer partition.mu.RUnlock()
	return partition.tree.Search(key)
}

// Insert 插入操作
func (pb *PartitionedBTree) Insert(key int64, value interface{}) {
	partition := pb.getPartition(key)
	partition.mu.Lock()
	defer partition.mu.Unlock()
	partition.tree.Insert(key, value)
}

// Delete 删除操作
func (pb *PartitionedBTree) Delete(key int64) {
	partition := pb.getPartition(key)
	partition.mu.Lock()
	defer partition.mu.Unlock()
	partition.tree.Delete(key)
}

// PartitionedMixedTest 分区B树的多线程混合操作测试
type PartitionedMixedTest struct {
	tree        *PartitionedBTree
	data        []int64
	queryKeyPool []int64
	totalOps    int
	insertRatio float64
	deleteRatio float64
	
	// 性能统计
	results      []PerformanceResult
	metricsMutex sync.Mutex
}

// NewPartitionedMixedTest 创建新的分区B树混合测试
func NewPartitionedMixedTest(tree *PartitionedBTree, data []int64, queryKeyPool []int64, totalOps int, insertRatio, deleteRatio float64) *PartitionedMixedTest {
	return &PartitionedMixedTest{
		tree:         tree,
		data:         data,
		queryKeyPool: queryKeyPool,
		totalOps:     totalOps,
		insertRatio:  insertRatio,
		deleteRatio:  deleteRatio,
		results:      make([]PerformanceResult, 0),
	}
}

// RunTest 运行分区B树优化的混合操作测试
func (pmt *PartitionedMixedTest) RunTest() {
	fmt.Println("===== 分区B树优化的多线程混合操作测试 =====")
	
	// 预热系统
	fmt.Println("正在进行系统预热...")
	pmt.warmup()
	fmt.Println("系统预热完成")
	
	// 测试不同线程数
	for threadCount := MinThreads; threadCount <= MaxThreads; threadCount *= 2 {
		pmt.runSingleTest(threadCount)
	}
	
	// 生成分析报告
	pmt.generateReport()
}

// warmup 系统预热
func (pmt *PartitionedMixedTest) warmup() {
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
				key := pmt.queryKeyPool[rand.Intn(len(pmt.queryKeyPool))]
				pmt.tree.Search(key)
			case 1: // 插入
				keyCounterMutex.Lock()
				key := keyCounter
				keyCounter++
				keyCounterMutex.Unlock()
				pmt.tree.Insert(key, i)
			case 2: // 删除
				key := pmt.queryKeyPool[rand.Intn(len(pmt.queryKeyPool))]
				pmt.tree.Delete(key)
			}
		}
	}
	
	// 使用固定线程池执行预热任务
	pool := NewOptimizedFixedThreadPool(runtime.NumCPU())
	pool.SubmitBatch(tasks)
	pool.Wait()
}

// runSingleTest 运行指定线程数的测试
func (pmt *PartitionedMixedTest) runSingleTest(threadCount int) {
	fmt.Printf("测试 %d 线程进行 %d 次混合操作(读:%.0f%%,写:%.0f%%,删:%.0f%%)...\n",
		threadCount, pmt.totalOps, (1-pmt.insertRatio-pmt.deleteRatio)*100, pmt.insertRatio*100, pmt.deleteRatio*100)
	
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
	tasks := make([]Task, pmt.totalOps)
	for i := 0; i < pmt.totalOps; i++ {
		finalI := i
		tasks[i] = func() {
			r := rand.Float64()
			
			if r < pmt.insertRatio {
				// 插入操作
				keyCounterMutex.Lock()
				key := keyCounter
				keyCounter++
				keyCounterMutex.Unlock()
				pmt.tree.Insert(key, finalI)
				
				countMutex.Lock()
				insertCount++
				countMutex.Unlock()
			} else if r < pmt.insertRatio+pmt.deleteRatio {
				// 删除操作
				key := pmt.queryKeyPool[rand.Intn(len(pmt.queryKeyPool))]
				pmt.tree.Delete(key)
				
				countMutex.Lock()
				deleteCount++
				countMutex.Unlock()
			} else {
				// 搜索操作
				key := pmt.queryKeyPool[rand.Intn(len(pmt.queryKeyPool))]
				pmt.tree.Search(key)
				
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
	averageNsPerOp := float64(totalDuration.Nanoseconds()) / float64(pmt.totalOps)
	throughput := int64(float64(pmt.totalOps) / totalDuration.Seconds())
	
	// 计算加速比
	speedup := 1.0
	if threadCount == 1 {
		speedup = 1.0
	} else if len(pmt.results) > 0 {
		// 使用第一个结果（单线程）作为基准
		baseline := pmt.results[0]
		speedup = float64(baseline.AverageNsPerOp) / averageNsPerOp
	}
	
	// 存储结果
	result := PerformanceResult{
		ThreadCount:    threadCount,
		QueryCount:     pmt.totalOps,
		TotalDuration:  totalDuration,
		AverageNsPerOp: averageNsPerOp,
		Throughput:     throughput,
		Speedup:        speedup,
	}
	
	pmt.metricsMutex.Lock()
	pmt.results = append(pmt.results, result)
	pmt.metricsMutex.Unlock()
	
	// 打印结果
	fmt.Printf("%d 线程混合操作完成，总耗时: %v\n", threadCount, totalDuration)
	fmt.Printf("总操作数: %d，平均每次操作耗时: %.2f 纳秒\n", pmt.totalOps, averageNsPerOp)
	fmt.Printf("吞吐量: %d 次/秒\n", throughput)
	fmt.Printf("操作分布 - 搜索: %d, 插入: %d, 删除: %d\n", searchCount, insertCount, deleteCount)
	if threadCount > 1 {
		fmt.Printf("加速比: %.2f\n", speedup)
	}
	fmt.Println()
}

// generateReport 生成性能分析报告
func (pmt *PartitionedMixedTest) generateReport() {
	fmt.Println("\n===== 分区B树优化混合操作性能分析 =====")
	fmt.Println("\n性能测试结果汇总:")
	fmt.Println("线程数 | 操作次数 | 总耗时 | 平均每次操作(ns) | 吞吐量(次/秒) | 加速比")
	fmt.Println("-------|---------|--------|----------------|--------------|--------")
	
	pmt.metricsMutex.Lock()
	defer pmt.metricsMutex.Unlock()
	
	for _, result := range pmt.results {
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
	fmt.Println("\n## 分区B树优化效果分析")
	fmt.Println("- **分区锁竞争**: 通过数据分区大幅减少了锁竞争")
	fmt.Println("- **缓存局部性**: 每个分区独立操作，提高了缓存命中率")
	fmt.Println("- **可扩展性**: 分区数量可随CPU核心数调整")
	
	fmt.Println("\n## 性能优化总结")
	if len(pmt.results) >= 2 {
		baseline := pmt.results[0] // 单线程结果
		bestResult := pmt.results[0]
		for _, result := range pmt.results {
			if result.Throughput > bestResult.Throughput {
				bestResult = result
			}
		}
		
		improvement := float64(bestResult.Throughput-baseline.Throughput) / float64(baseline.Throughput) * 100
		fmt.Printf("- **最佳性能提升**: %.1f%%\n", improvement)
		fmt.Printf("- **最佳线程数**: %d线程\n", bestResult.ThreadCount)
		fmt.Printf("- **峰值吞吐量**: %d 次/秒\n", bestResult.Throughput)
		fmt.Printf("- **分区数量**: %d\n", pmt.tree.partitionCount)
	}
}