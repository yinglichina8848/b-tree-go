package main

import (
	"flag"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"time"

	"db-go/btree"
)

const (
	// 测试数据规模
	DataSize = 1_000_000 // 100万个整数作为基础数据（快速测试用）
	// 测试的线程数范围
	MinThreads = 1
	MaxThreads = 16
	// B树的度 - 设为数据库系统常用的值
	BTreeDegree = 128
	// 测试的查询规模
	SmallQueryCount  = 10_000   // 1万次查询 - 轻负载测试
	MediumQueryCount = 100_000  // 10万次查询 - 中等负载测试
	LargeQueryCount  = 1_000_000 // 100万次查询 - 高负载测试
)

// generateTestData 生成测试数据
func generateTestData(size int) []int64 {
	data := make([]int64, size)
	uniqueMap := make(map[int64]struct{}, size)

	for i := 0; i < size; i++ {
		var num int64
		for {
			num = rand.Int63()
			if _, exists := uniqueMap[num]; !exists {
				uniqueMap[num] = struct{}{}
				break
			}
		}
		data[i] = num
	}

	return data
}

// testSingleThreadInsert 测试单线程插入性能
func testSingleThreadInsert(tree *btree.BTree, data []int64) time.Duration {
	start := time.Now()

	for i, key := range data {
		tree.Insert(key, i)
		if i > 0 && i%(len(data)/10) == 0 {
			fmt.Printf("插入进度: %d%%\n", i*100/len(data))
		}
	}
	duration := time.Since(start)
	fmt.Printf("B树中实际存储的项目数: %d\n", tree.Size())
	return duration
}

// PerformanceResult 定义性能测试结果的数据结构
type PerformanceResult struct {
	ThreadCount    int
	QueryCount     int
	TotalDuration  time.Duration
	AverageNsPerOp float64
	Throughput     int64   // 每秒操作数
	Speedup        float64 // 相对于单线程的加速比
}

// formatDuration 格式化持续时间显示
func formatDuration(d time.Duration) string {
	if d.Seconds() < 1 {
		return fmt.Sprintf("%.2fms", d.Seconds()*1000)
	} else if d.Minutes() < 1 {
		return fmt.Sprintf("%.2fs", d.Seconds())
	} else {
		return fmt.Sprintf("%.2fm", d.Minutes())
	}
}

// generateQueryKeyPool 生成查询键池
func generateQueryKeyPool(data []int64, poolSize int) []int64 {
	fmt.Printf("正在生成查询键池（%d个键）...\n", poolSize)
	queryKeys := make([]int64, poolSize)
	for i := range queryKeys {
		queryKeys[i] = data[rand.Intn(len(data))]
	}
	fmt.Println("查询键池生成完成")
	return queryKeys
}

// verifyTreeData 验证B树中的数据完整性
func verifyTreeData(tree *btree.BTree, data []int64) {
	fmt.Println("\n===== 验证数据完整性 ====")
	verifyCount := 1000
	if len(data) < verifyCount {
		verifyCount = len(data)
	}

	for i := 0; i < verifyCount; i++ {
		idx := rand.Intn(len(data))
		key := data[idx]
		value, found := tree.Search(key)
		if !found || value.(int) != idx {
			fmt.Printf("数据验证失败！键: %d, 预期值: %d, 实际值: %v\n", key, idx, value)
			return
		}
	}

	fmt.Println("数据验证成功，随机抽查的", verifyCount, "个元素全部正确\n")
}

func main() {
	// 解析命令行参数
	var runQuick bool
	var runWorkStealing bool
	var runSimpleFixed bool
	var runPartitioned bool
	var runReadWriteSeparated bool
	
	flag.BoolVar(&runQuick, "quick", false, "运行快速测试")
	flag.BoolVar(&runWorkStealing, "work-stealing", false, "运行工作窃取优化测试")
	flag.BoolVar(&runSimpleFixed, "simple-fixed", false, "运行简单固定线程池优化测试")
	flag.BoolVar(&runPartitioned, "partitioned", false, "运行分区B树优化测试")
	flag.BoolVar(&runReadWriteSeparated, "read-write-separated", false, "运行读写分离优化测试")
	flag.Parse()
	
	// 如果没有指定任何测试类型，则运行所有测试
	if !runQuick && !runWorkStealing && !runSimpleFixed && !runPartitioned && !runReadWriteSeparated {
		runQuick = true
		runWorkStealing = true
		runSimpleFixed = true
		runPartitioned = true
		runReadWriteSeparated = true
	}
	
	fmt.Println("B树多线程性能优化测试系统")
	fmt.Printf("系统CPU核心数: %d\n", runtime.NumCPU())
	fmt.Printf("测试时间: %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Println()
	
	// 生成测试数据
	fmt.Println("正在生成测试数据...")
	data := generateTestData(DataSize)
	fmt.Printf("生成 %d 个测试数据完成\n\n", DataSize)
	
	// 创建B树并插入数据
	fmt.Println("正在构建B树索引...")
	tree := btree.NewBTree(BTreeDegree)
	insertDuration := testSingleThreadInsert(tree, data)
	fmt.Printf("单线程插入 %d 个数据完成，耗时: %v\n", DataSize, insertDuration)
	fmt.Printf("B树中实际存储的项目数: %d\n\n", tree.Size())
	
	// 验证数据完整性
	verifyTreeData(tree, data)
	
	// 生成查询键池
	queryKeyPoolSize := 10_000_000
	if len(data) < queryKeyPoolSize {
		queryKeyPoolSize = len(data)
	}
	queryKeyPool := generateQueryKeyPool(data, queryKeyPoolSize)
	
	// 运行工作窃取优化测试
	if runWorkStealing {
		fmt.Println("\n" + strings.Repeat("=", 60))
		fmt.Println("运行工作窃取优化测试...")
		
		workStealingTest := NewWorkStealingMixedTest(tree, data, queryKeyPool, 100_000, 0.25, 0.25)
		workStealingTest.RunTest()
	}
	
	// 运行简单固定线程池优化测试
	if runSimpleFixed {
		fmt.Println("\n" + strings.Repeat("=", 60))
		fmt.Println("运行简单固定线程池优化测试...")
		
		simpleFixedTest := NewSimpleFixedMixedTest(tree, data, queryKeyPool, 100_000, 0.25, 0.25)
		simpleFixedTest.RunTest()
	}
	
	// 运行分区B树优化测试
	if runPartitioned {
		fmt.Println("\n" + strings.Repeat("=", 60))
		fmt.Println("运行分区B树优化测试...")
		
		partitionedTree := NewPartitionedBTree(runtime.NumCPU())
		partitionedTest := NewPartitionedMixedTest(partitionedTree, data, queryKeyPool, 100_000, 0.25, 0.25)
		partitionedTest.RunTest()
	}
	
	// 运行读写分离优化测试
	if runReadWriteSeparated {
		fmt.Println("\n" + strings.Repeat("=", 60))
		fmt.Println("运行读写分离优化测试...")
		
		rwTree := NewReadWriteSeparatedBTree(128, 10000)
		rwTest := NewReadWriteSeparatedMixedTest(rwTree, data, queryKeyPool, 100_000, 0.25, 0.25)
		rwTest.RunTest()
		rwTree.Close()
	}
	
	fmt.Println("\n所有测试完成！")
}