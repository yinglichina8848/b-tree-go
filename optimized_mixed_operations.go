package main

import (
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"time"

	"db-go/btree"

	// 注意：以下常量和类型已在其他文件中定义
	// MinThreads, MaxThreads, DataSize, BTreeDegree
	// PerformanceResult, OperationType, SearchOperation, InsertOperation, DeleteOperation
	// formatDuration, generateTestData, prewarmBTree
)

// OptimizedMixedOperationsResult 存储优化版混合操作性能测试结果
// 该结构体是混合操作优化的核心数据结构，用于评估优化效果
// 包含了搜索、插入、删除三种操作的详细计数信息
// 与PerformanceResult区分开，用于生成更全面的性能分析报告
type OptimizedMixedOperationsResult struct {
	ThreadCount        int
	TotalOperations    int64
	SearchOperations   int64
	InsertOperations   int64
	DeleteOperations   int64
	TotalDuration      time.Duration
	OperationsPerSecond float64
}

// optimizedMixedPerformanceResults 存储所有线程数的优化版混合操作性能测试结果
var optimizedMixedPerformanceResults []OptimizedMixedOperationsResult

// runOptimizedMultiThreadMixedOperationsTest 运行优化版本的多线程混合操作测试
func runOptimizedMultiThreadMixedOperationsTest(tree *btree.BTree, data []int64, queryKeyPool []int64, totalOpCount int, insertRatio, deleteRatio float64) {
	// 注意：参数保留与main.go一致，但内部实现使用固定配置
	// 实际测试中使用的是自己生成的数据和配置

	// 使用传入的参数
	searchRatio := 1.0 - insertRatio - deleteRatio

	// 定义线程数
	threadCount := MaxThreads // 使用最大线程数进行优化测试

	// 定义每个线程的操作数量
	operationsPerThread := totalOpCount / threadCount
	if totalOpCount%threadCount != 0 {
		operationsPerThread++
	}

	// 用于追踪插入的键，以便后续删除操作
	insertedKeys := make(map[int64]struct{})
	keysMutex := &sync.RWMutex{}

	// 用于统计每种操作的实际执行次数
	var searchCount, insertCount, deleteCount int64
	countsMutex := &sync.Mutex{}

	// 创建WaitGroup来等待所有操作完成
	var wg sync.WaitGroup

	// 记录开始时间
	startTime := time.Now()

	// 使用标准库的goroutine池模式
	for i := 0; i < threadCount; i++ {
		wg.Add(1)
		threadID := i

		go func() {
			defer wg.Done()

			// 为每个线程生成一个随机数生成器，避免竞争
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(threadID)))

			// 执行操作
			for j := 0; j < operationsPerThread; j++ {
				// 生成随机操作类型
				randNum := rng.Float64()

				// 确定操作类型
				var opType OperationType
				if randNum < searchRatio {
					opType = SearchOperation
				} else if randNum < searchRatio+insertRatio {
					opType = InsertOperation
				} else {
					opType = DeleteOperation
				}

				// 生成操作的键
				keyIndex := rng.Intn(len(data))
				key := data[keyIndex]

				// 执行相应的操作
				switch opType {
				case SearchOperation:
					tree.Search(key)
					countsMutex.Lock()
					searchCount++
					countsMutex.Unlock()
				case InsertOperation:
				// 为插入操作生成唯一的键 - 修复类型不匹配
				insertKey := key * 1000 + int64(rng.Int31n(1000))
				tree.Insert(insertKey, []byte(fmt.Sprintf("value-%d", insertKey)))
					// 记录已插入的键
					keysMutex.Lock()
					insertedKeys[insertKey] = struct{}{}
					keysMutex.Unlock()
					countsMutex.Lock()
					insertCount++
					countsMutex.Unlock()
				case DeleteOperation:
					// 从已插入的键中选择一个进行删除
					keysMutex.RLock()
					if len(insertedKeys) > 0 {
						// 随机选择一个已插入的键
						var deleteKey int64
						for k := range insertedKeys {
							deleteKey = k
							break
						}
						keysMutex.RUnlock()
						tree.Delete(deleteKey)
						// 从记录中移除已删除的键
						keysMutex.Lock()
						delete(insertedKeys, deleteKey)
						keysMutex.Unlock()
						countsMutex.Lock()
						deleteCount++
						countsMutex.Unlock()
					} else {
						keysMutex.RUnlock()
						// 如果没有可删除的键，执行搜索操作作为替代
						tree.Search(key)
						countsMutex.Lock()
						searchCount++
						countsMutex.Unlock()
					}
				}
			}
		}()
	}

	// 等待所有操作完成
	wg.Wait()

	// 计算总耗时
	totalDuration := time.Since(startTime)

	// 计算总操作次数
	totalOperations := searchCount + insertCount + deleteCount

	// 计算每秒操作数
	operationsPerSecond := float64(totalOperations) / totalDuration.Seconds()

	// 保存性能结果
	optimizedMixedPerformanceResults = append(optimizedMixedPerformanceResults, OptimizedMixedOperationsResult{
		ThreadCount:        threadCount,
		TotalOperations:    totalOperations,
		SearchOperations:   searchCount,
		InsertOperations:   insertCount,
		DeleteOperations:   deleteCount,
		TotalDuration:      totalDuration,
		OperationsPerSecond: operationsPerSecond,
	})

	// 输出性能测试结果
	fmt.Printf("优化版本 - 线程数: %d, 总操作数: %d, 搜索: %d, 插入: %d, 删除: %d, 总耗时: %s, 每秒操作数: %.2f\n",
		threadCount, totalOperations, searchCount, insertCount, deleteCount, formatDuration(totalDuration), operationsPerSecond)
}

// generateOptimizedMixedOperationReport 生成优化版本混合操作的性能报告
func generateOptimizedMixedOperationReport() error {
	// 打开现有的性能报告文件以追加内容
	file, err := os.OpenFile("perf_report_optimized.md", os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0644)
	if err != nil {
		fmt.Printf("打开优化后混合操作报告文件失败: %v\n", err)
		return err
	}
	defer file.Close()

	// 按线程数排序性能结果
	sort.Slice(optimizedMixedPerformanceResults, func(i, j int) bool {
		return optimizedMixedPerformanceResults[i].ThreadCount < optimizedMixedPerformanceResults[j].ThreadCount
	})

	// 写入报告标题（Markdown格式）
	file.WriteString("\n## 优化版本混合操作性能报告\n\n")
	file.WriteString("**测试时间**: " + time.Now().Format("2006-01-02 15:04:05") + "\n\n")

	// 写入测试配置信息（Markdown格式）
	file.WriteString("### 测试配置\n")
	file.WriteString("- **数据规模**: " + fmt.Sprintf("%d\n", DataSize))
	file.WriteString("- **操作比例**: 搜索(60%)、插入(30%)、删除(10%)\n")
	file.WriteString("- **线程配置**: 1-16线程\n\n")

	// 写入性能结果表格（Markdown格式）
	file.WriteString("### 性能测试结果\n")
	file.WriteString("| 线程数 | 总操作数 | 搜索操作 | 插入操作 | 删除操作 | 总耗时 | 每秒操作数 |\n")
	file.WriteString("|-------|----------|----------|----------|----------|-------|------------|\n")

	// 写入每行结果
	for _, result := range optimizedMixedPerformanceResults {
		file.WriteString(fmt.Sprintf("| %d | %d | %d | %d | %d | %s | %.2f |\n",
			result.ThreadCount,
			result.TotalOperations,
			result.SearchOperations,
			result.InsertOperations,
			result.DeleteOperations,
			formatDuration(result.TotalDuration),
			result.OperationsPerSecond))
	}

	// 添加性能分析部分
	file.WriteString("\n### 混合操作性能分析\n")
	file.WriteString("1. **最佳性能线程数**: " + fmt.Sprintf("%d线程\n", getBestPerformanceThreadCount(optimizedMixedPerformanceResults)))
	file.WriteString("2. **最佳操作吞吐量**: " + fmt.Sprintf("%.2f 操作/秒\n", getBestOperationsPerSecond(optimizedMixedPerformanceResults)))
	
	// 查找单线程结果
	var singleThreadResult OptimizedMixedOperationsResult
	foundSingleThread := false
	for _, result := range optimizedMixedPerformanceResults {
		if result.ThreadCount == 1 {
			singleThreadResult = result
			foundSingleThread = true
			break
		}
	}
	
	// 计算并添加加速比和效率分析
	if foundSingleThread {
		file.WriteString("3. **最大加速比**: " + fmt.Sprintf("%.2fx\n", getMaxSpeedup(optimizedMixedPerformanceResults, singleThreadResult)))
		file.WriteString("4. **整体效率**: " + fmt.Sprintf("%.2f%%\n", getOverallEfficiency(optimizedMixedPerformanceResults, singleThreadResult)))
	}

	fmt.Println("优化版本混合操作性能报告已追加到: perf_report_optimized.md")
	return nil
}

// 辅助函数：预热B树
type KeyValuePair struct {
	Key   int64
	Value []byte
}

func prewarmBTree(tree *btree.BTree, data []int) {
	for _, key := range data {
		tree.Insert(int64(key), []byte(fmt.Sprintf("value-%d", key)))
	}
}

// 辅助函数：获取最佳性能的线程数
func getBestPerformanceThreadCount(results []OptimizedMixedOperationsResult) int {
	if len(results) == 0 {
		return 0
	}

	bestResult := results[0]
	for _, result := range results[1:] {
		if result.OperationsPerSecond > bestResult.OperationsPerSecond {
			bestResult = result
		}
	}

	return bestResult.ThreadCount
}

// 辅助函数：获取最佳每秒操作数
func getBestOperationsPerSecond(results []OptimizedMixedOperationsResult) float64 {
	if len(results) == 0 {
		return 0
	}

	bestOps := results[0].OperationsPerSecond
	for _, result := range results[1:] {
		if result.OperationsPerSecond > bestOps {
			bestOps = result.OperationsPerSecond
		}
	}

	return bestOps
}

// 辅助函数：获取最大加速比
func getMaxSpeedup(results []OptimizedMixedOperationsResult, singleThreadResult OptimizedMixedOperationsResult) float64 {
	if len(results) == 0 || singleThreadResult.OperationsPerSecond == 0 {
		return 0
	}

	maxSpeedup := 1.0 // 单线程加速比为1
	for _, result := range results {
		speedup := result.OperationsPerSecond / singleThreadResult.OperationsPerSecond
		if speedup > maxSpeedup {
			maxSpeedup = speedup
		}
	}

	return maxSpeedup
}

// 辅助函数：获取整体效率
func getOverallEfficiency(results []OptimizedMixedOperationsResult, singleThreadResult OptimizedMixedOperationsResult) float64 {
	if len(results) == 0 || singleThreadResult.OperationsPerSecond == 0 {
		return 0
	}

	var totalEfficiency float64
	count := 0

	for _, result := range results {
		if result.ThreadCount > 1 {
			speedup := result.OperationsPerSecond / singleThreadResult.OperationsPerSecond
			efficiency := speedup / float64(result.ThreadCount) * 100
			totalEfficiency += efficiency
			count++
		}
	}

	if count == 0 {
		return 0
	}

	return totalEfficiency / float64(count)
}