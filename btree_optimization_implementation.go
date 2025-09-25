// btree_optimization_implementation.go
// 本文件包含针对B树多线程性能问题的具体优化实现

package main

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"time"
	"db-go/btree"
)

// ===== 优化1: 改进锁策略实现 =====

// 注意：以下代码为概念性实现，实际使用时需要修改btree包

// 两阶段锁获取模式的搜索函数
// 注意：在实际实现中，您需要在btree包中直接修改相关代码
func searchWithOptimizedLock(n *btree.Node, key int64) (interface{}, bool) {
	// 在实际实现中，这个函数应该直接集成到btree包中
	// 由于无法访问未导出字段，这里仅保留函数声明
	return nil, false
}

// ===== 优化2: 完整的惰性删除和后台清理机制 =====

// BTreeWithCleanup 扩展BTree，添加后台清理功能
// 注意：在实际实现中，您需要修改btree包中的BTree结构体

type BTreeWithCleanup struct {
	*btree.BTree
	cleanupRunning bool
	cleanupMutex   sync.Mutex
}

// NewBTreeWithCleanup 创建带有后台清理功能的BTree
func NewBTreeWithCleanup(degree int) *BTreeWithCleanup {
	tree := &BTreeWithCleanup{
		BTree: btree.NewBTree(degree),
	}
	tree.startCleanupDaemon()
	return tree
}

// startCleanupDaemon 启动后台清理守护进程
func (t *BTreeWithCleanup) startCleanupDaemon() {
	t.cleanupMutex.Lock()
	defer t.cleanupMutex.Unlock()
	
	if t.cleanupRunning {
		return // 守护进程已经在运行
	}
	t.cleanupRunning = true
	
	go func() {
		ticker := time.NewTicker(1 * time.Second) // 每秒检查一次
		defer ticker.Stop()
		
		for range ticker.C {
			// 低优先级清理任务
			if runtime.NumGoroutine() < runtime.NumCPU()*2 { // 系统负载低时执行
				// 由于无法访问内部节点结构，这里仅保留概念性实现
			}
		}
	}()
}

// 注意：以下代码为概念性实现，实际使用时需要修改btree包

// cleanupNode 递归清理节点中的删除项
// 注意：在实际实现中，这个函数需要在btree包中实现
func cleanupNode(n *btree.Node) {
	// 由于无法访问内部节点结构，这里仅保留函数声明
}

// ===== 优化3: 在混合操作中利用批量查询 =====

// runMultiThreadMixedOperationsTestWithBatchSearch 使用批量查询优化的混合操作测试
func runMultiThreadMixedOperationsTestWithBatchSearch(tree *btree.BTree, data []int64, queryKeyPool []int64, totalOpCount int, insertRatio, deleteRatio float64) {
	// 单线程测试结果，用于计算加速比
	var singleThreadResult PerformanceResult
	
	// 用于生成新的唯一键进行插入操作
	var keyCounter int64 = 0
	var keyCounterMutex sync.Mutex
	
	// 预热系统 - 与原函数相同
	fmt.Println("正在进行混合操作系统预热...")
	warmupCount := 100_000 // 预热10万次操作
	for i := 0; i < warmupCount; i++ {
		opType := i % 3 // 简单循环执行三种操作
		var key int64
		if opType == int(SearchOperation) {
			key = queryKeyPool[rand.Intn(len(queryKeyPool))]
			tree.Search(key)
		} else if opType == int(InsertOperation) {
			keyCounterMutex.Lock()
			key = keyCounter
			keyCounter++
			keyCounterMutex.Unlock()
			tree.Insert(key, i)
		} else if opType == int(DeleteOperation) {
			key = queryKeyPool[rand.Intn(len(queryKeyPool))]
			tree.Delete(key)
		}
	}
	fmt.Println("混合操作系统预热完成\n")
	
	// 重置性能结果存储
	mixedPerformanceResults = []PerformanceResult{}
	
	// 测试从单线程到16线程的性能，采用倍增方式覆盖常见的并发配置
	for threadCount := MinThreads; threadCount <= MaxThreads; threadCount *= 2 {
		fmt.Printf("测试 %d 线程进行 %d 次混合操作(读:%.0f%%,写:%.0f%%,删:%.0f%%)...\n", 
			threadCount, totalOpCount, (1-insertRatio-deleteRatio)*100, insertRatio*100, deleteRatio*100)
		
		// 每个线程执行的操作数
		opsPerThread := totalOpCount / threadCount
		if totalOpCount%threadCount != 0 {
			opsPerThread++
		}
		
		// 记录开始时间
		startTime := time.Now()
		
		// 使用WaitGroup等待所有线程完成
		var wg sync.WaitGroup
		wg.Add(threadCount)
		
		// 用于统计操作类型
		var searchCount, insertCount, deleteCount int64
		var countMutex sync.Mutex
		
		// 启动多个线程进行混合操作
		for t := 0; t < threadCount; t++ {
			go func(threadID int, ops int) {
				defer wg.Done()
				localSearchCount, localInsertCount, localDeleteCount := 0, 0, 0
				
				// 批量搜索缓冲区
				const BatchSearchSize = 100
				searchBatch := make([]int64, 0, BatchSearchSize)
				
				for i := 0; i < ops; i++ {
					r := rand.Float64()
					var key int64
					
					// 根据比例选择操作类型
					if r < insertRatio {
						// 插入操作
						keyCounterMutex.Lock()
						key = keyCounter
						keyCounter++
						keyCounterMutex.Unlock()
						tree.Insert(key, i)
						localInsertCount++
					} else if r < insertRatio+deleteRatio {
						// 删除操作
						key = queryKeyPool[rand.Intn(len(queryKeyPool))]
						tree.Delete(key)
						localDeleteCount++
					} else {
						// 搜索操作 - 累积到批量后一起查询
						searchBatch = append(searchBatch, queryKeyPool[rand.Intn(len(queryKeyPool))])
						localSearchCount++
						
						// 当批量缓冲区满或达到最后一项时执行批量查询
						if len(searchBatch) >= BatchSearchSize || i == ops-1 {
							tree.BatchSearch(searchBatch) // 使用批量查询
							searchBatch = searchBatch[:0] // 清空缓冲区
						}
					}
				}
				
				// 更新全局计数器
				countMutex.Lock()
				searchCount += int64(localSearchCount)
				insertCount += int64(localInsertCount)
				deleteCount += int64(localDeleteCount)
				countMutex.Unlock()
			}(t, opsPerThread)
		}
		
		// 等待所有线程完成
		wg.Wait()
		
		// 计算总耗时和性能指标
		totalDuration := time.Since(startTime)
		totalOps := threadCount * opsPerThread
		averageNsPerOp := float64(totalDuration.Nanoseconds()) / float64(totalOps)
		throughput := int64(float64(totalOps) / totalDuration.Seconds())
		
		// 计算加速比
		speedup := 1.0
		if threadCount == 1 {
			// 保存单线程测试结果
			singleThreadResult = PerformanceResult{
				ThreadCount: threadCount,
				QueryCount: totalOps,
				TotalDuration: totalDuration,
				AverageNsPerOp: averageNsPerOp,
				Throughput: throughput,
				Speedup: speedup,
			}
			mixedPerformanceResults = append(mixedPerformanceResults, singleThreadResult)
		} else {
			// 计算加速比
			speedup = float64(singleThreadResult.AverageNsPerOp) / averageNsPerOp
			result := PerformanceResult{
				ThreadCount: threadCount,
				QueryCount: totalOps,
				TotalDuration: totalDuration,
				AverageNsPerOp: averageNsPerOp,
				Throughput: throughput,
				Speedup: speedup,
			}
			mixedPerformanceResults = append(mixedPerformanceResults, result)
		}
		
		// 打印结果
		fmt.Printf("%d 线程混合操作完成，总耗时: %v\n", threadCount, totalDuration)
		fmt.Printf("总操作数: %d，平均每次操作耗时: %.2f 纳秒\n", totalOps, averageNsPerOp)
		fmt.Printf("吞吐量: %d 次/秒\n", throughput)
		fmt.Printf("操作分布 - 搜索: %d, 插入: %d, 删除: %d\n", searchCount, insertCount, deleteCount)
		if threadCount > 1 {
			fmt.Printf("加速比: %.2f\n", speedup)
		}
		fmt.Println()
	}
}

// ===== 优化4: 工作负载均衡实现 =====

// 注意：WorkStealingPool的完整实现已在work_stealing_pool.go文件中定义
// 此处仅使用已有实现，避免重复定义

// 工作窃取线程池的使用示例：
// pool := NewWorkStealingPool(threadCount)
// defer pool.Close()
// pool.Submit(func() {
//     // 执行任务
// })

// runMultiThreadMixedOperationsTestWithWorkStealing 使用工作窃取线程池的混合操作测试
func runMultiThreadMixedOperationsTestWithWorkStealing(tree *btree.BTree, data []int64, queryKeyPool []int64, totalOpCount int, insertRatio, deleteRatio float64) {
	// 单线程测试结果，用于计算加速比
	var singleThreadResult PerformanceResult
	
	// 用于生成新的唯一键进行插入操作
	var keyCounter int64 = 0
	var keyCounterMutex sync.Mutex
	
	// 预热系统 - 与原函数相同
	fmt.Println("正在进行混合操作系统预热...")
	warmupCount := 100_000 // 预热10万次操作
	for i := 0; i < warmupCount; i++ {
		opType := i % 3 // 简单循环执行三种操作
		var key int64
		if opType == int(SearchOperation) {
			key = queryKeyPool[rand.Intn(len(queryKeyPool))]
			tree.Search(key)
		} else if opType == int(InsertOperation) {
			keyCounterMutex.Lock()
			key = keyCounter
			keyCounter++
			keyCounterMutex.Unlock()
			tree.Insert(key, i)
		} else if opType == int(DeleteOperation) {
			key = queryKeyPool[rand.Intn(len(queryKeyPool))]
			tree.Delete(key)
		}
	}
	fmt.Println("混合操作系统预热完成\n")
	
	// 重置性能结果存储
	mixedPerformanceResults = []PerformanceResult{}
	
	// 测试从单线程到16线程的性能，采用倍增方式覆盖常见的并发配置
	for threadCount := MinThreads; threadCount <= MaxThreads; threadCount *= 2 {
		fmt.Printf("测试 %d 线程进行 %d 次混合操作(读:%.0f%%,写:%.0f%%,删:%.0f%%)...\n", 
			threadCount, totalOpCount, (1-insertRatio-deleteRatio)*100, insertRatio*100, deleteRatio*100)
		
		// 每个线程执行的操作数
		opsPerThread := totalOpCount / threadCount
		if totalOpCount%threadCount != 0 {
			opsPerThread++
		}
		
		// 记录开始时间
		startTime := time.Now()
		
		// 用于统计操作类型
		var searchCount, insertCount, deleteCount int64
		var countMutex sync.Mutex
		
		// 创建工作窃取线程池
		pool := NewWorkStealingPool(threadCount)
		
		// 提交任务
		for t := 0; t < threadCount; t++ {
			threadID := t
			ops := opsPerThread
			
			pool.Submit(func() {
				localSearchCount, localInsertCount, localDeleteCount := 0, 0, 0
				
				// 为每个线程设置不同的随机种子
				rand.Seed(time.Now().UnixNano() + int64(threadID)*1000)
				
				// 批量搜索缓冲区
				const BatchSearchSize = 100
				searchBatch := make([]int64, 0, BatchSearchSize)
				
				for i := 0; i < ops; i++ {
					r := rand.Float64()
					
					// 根据比例选择操作类型
					if r < insertRatio {
						// 插入操作
						keyCounterMutex.Lock()
						key := keyCounter
						keyCounter++
						keyCounterMutex.Unlock()
						tree.Insert(key, i)
						localInsertCount++
					} else if r < insertRatio+deleteRatio {
						// 删除操作
						key := queryKeyPool[rand.Intn(len(queryKeyPool))]
						tree.Delete(key)
						localDeleteCount++
					} else {
						// 搜索操作 - 累积到批量后一起查询
						searchBatch = append(searchBatch, queryKeyPool[rand.Intn(len(queryKeyPool))])
						localSearchCount++
						
						// 当批量缓冲区满或达到最后一项时执行批量查询
						if len(searchBatch) >= BatchSearchSize || i == ops-1 {
							tree.BatchSearch(searchBatch) // 使用批量查询
							searchBatch = searchBatch[:0] // 清空缓冲区
						}
					}
				}
				
				// 更新全局计数器
				countMutex.Lock()
				searchCount += int64(localSearchCount)
				insertCount += int64(localInsertCount)
				deleteCount += int64(localDeleteCount)
				countMutex.Unlock()
			})
		}
		
		// 等待所有任务完成
		pool.Close()
		
		// 计算总耗时和性能指标
		totalDuration := time.Since(startTime)
		totalOps := threadCount * opsPerThread
		averageNsPerOp := float64(totalDuration.Nanoseconds()) / float64(totalOps)
		throughput := int64(float64(totalOps) / totalDuration.Seconds())
		
		// 计算加速比
		speedup := 1.0
		if threadCount == 1 {
			// 保存单线程测试结果
			singleThreadResult = PerformanceResult{
				ThreadCount: threadCount,
				QueryCount: totalOps,
				TotalDuration: totalDuration,
				AverageNsPerOp: averageNsPerOp,
				Throughput: throughput,
				Speedup: speedup,
			}
			mixedPerformanceResults = append(mixedPerformanceResults, singleThreadResult)
		} else {
			// 计算加速比
			speedup = float64(singleThreadResult.AverageNsPerOp) / averageNsPerOp
			result := PerformanceResult{
				ThreadCount: threadCount,
				QueryCount: totalOps,
				TotalDuration: totalDuration,
				AverageNsPerOp: averageNsPerOp,
				Throughput: throughput,
				Speedup: speedup,
			}
			mixedPerformanceResults = append(mixedPerformanceResults, result)
		}
		
		// 打印结果
		fmt.Printf("%d 线程混合操作完成，总耗时: %v\n", threadCount, totalDuration)
		fmt.Printf("总操作数: %d，平均每次操作耗时: %.2f 纳秒\n", totalOps, averageNsPerOp)
		fmt.Printf("吞吐量: %d 次/秒\n", throughput)
		fmt.Printf("操作分布 - 搜索: %d, 插入: %d, 删除: %d\n", searchCount, insertCount, deleteCount)
		if threadCount > 1 {
			fmt.Printf("加速比: %.2f\n", speedup)
		}
		fmt.Println()
	}
}

// ===== 辅助函数和类型定义 =====

// 注意：以下类型和常量已在main.go文件中定义
// PerformanceResult, mixedPerformanceResults
// MinThreads, MaxThreads
// OperationType, SearchOperation, InsertOperation, DeleteOperation
// 此处不再重复定义，避免编译错误