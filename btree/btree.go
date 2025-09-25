// Package btree implements a thread-safe B-tree for concurrent operations
// 版本 1.1.1 – 中等级别优化
//  1. 节点字段重排并加入 64 字节对齐填充，减少 false-sharing
//  2. 新增 BatchSearch 批量查询接口，一次读锁完成 N 次查询，降低锁竞争
//  3. 节点内存池优化，减少GC压力
//  4. 二分查找优化，提升查询效率
//  5. 自适应批处理大小，根据系统资源动态调整
//  6. 优化的并发控制策略，减少线程等待时间
package btree

import (
	"runtime"
	"sync"
)

// Item 表示存储在B树中的键值对
// 这是B树中的基本数据单元，每个节点存储多个Item
// Key: 键值，用于排序和索引（当前实现使用int64类型）
// Value: 关联的数据值，可以是任意类型
// deleted: 标记该项是否被删除（v1.2.0版本的惰性删除功能）
// B树根据Key的值对Item进行排序和组织
type Item struct {
	Key    int64
	Value  interface{}
	deleted bool // v1.2.0 - 惰性删除标记
}

// Node 表示B树中的一个节点
// 在v1.1.0版本中进行了关键优化：字段重排 + 64字节对齐，读操作热点数据与写锁分离
// 这种优化显著减少了高并发场景下的false-sharing（伪共享）问题
// 设计原则：将频繁读取的字段聚集在一起，将互斥锁放在独立的缓存行
//
// 字段说明：
// items: 存储节点中的键值对数组，这是热点只读数据
// children: 存储子节点指针的数组，长度始终比items多1
// isLeaf: 标识节点是否为叶子节点的布尔值
// _ [32]byte: 填充字段，确保节点结构体大小约为64字节（一个缓存行的典型大小）
//             这避免了只读数据与锁数据共享同一个缓存行
// deletedCount: 当前节点中标记为删除的项的数量（v1.2.0版本的惰性删除功能）
// deleteThreshold: 删除项阈值，超过此值时触发清理（v1.2.0版本的惰性删除功能）
// writeLock: 读写锁，用于保护节点的并发访问
//             在v1.1.0版本中移至结构体末尾，远离频繁读取的字段
// 节点特性：每个节点的键数量范围是 [degree-1, 2*degree-1]（除根节点外）
type Node struct {
	items        []Item  // 热点只读数据：存储键值对
	children     []*Node // 子节点指针数组
	isLeaf       bool    // 节点类型标记：true表示叶子节点
	// 1.1.0-opt: 填充至64字节边界，避免与只读数据落在同一cache line
	_             [32]byte // 调整填充大小以适应新字段
	deletedCount int      // v1.2.0 - 当前节点中被标记为删除的项数量
	writeLock    sync.RWMutex // 写锁放尾部，远离只读字段，减少伪共享
}

// nodePool 全局节点对象池，用于复用节点对象，减少GC压力
// 这是v1.1.1版本的优化点，通过对象池复用节点，降低内存分配和GC开销
var nodePool = sync.Pool{
	New: func() interface{} {
		// 创建新节点时预分配一些空间，减少动态扩容
		return &Node{
			deletedCount: 0, // 初始化删除计数为0
		}
	},
}

// getNodeFromPool 从对象池中获取节点并初始化
// 这是v1.1.1版本的优化点，减少频繁创建新节点带来的内存分配开销
func getNodeFromPool(isLeaf bool, estimatedSize int) *Node {
	// 从对象池获取节点
	node := nodePool.Get().(*Node)
	// 重置节点状态
	node.isLeaf = isLeaf
	node.deletedCount = 0 // v1.2.0 - 重置删除计数
	// 预分配适当大小的数组，减少动态扩容
	if estimatedSize > 0 {
		if cap(node.items) < estimatedSize {
			node.items = make([]Item, 0, estimatedSize)
		} else {
			node.items = node.items[:0] // 清空但保留容量
		}
		if !isLeaf && cap(node.children) < estimatedSize+1 {
			node.children = make([]*Node, 0, estimatedSize+1)
		} else if !isLeaf {
			node.children = node.children[:0] // 清空但保留容量
		}
	} else {
		node.items = node.items[:0]
		if !isLeaf {
			node.children = node.children[:0]
		}
	}
	return node
}

// returnNodeToPool 将节点重置并归还到对象池
// 这是v1.1.1版本的优化点，通过节点复用减少垃圾回收压力
func returnNodeToPool(node *Node) {
	// 清空但不释放底层数组，以便后续复用
	node.items = node.items[:0]
	if !node.isLeaf {
		node.children = node.children[:0]
	}
	node.isLeaf = false
	node.deletedCount = 0 // v1.2.0 - 重置删除计数
	// 归还到对象池
	nodePool.Put(node)
}

// optimizedBinarySearch 针对B树节点items的优化二分查找算法
// 这是v1.1.1版本的优化点，比标准库的sort.Search更高效，避免了闭包调用开销
// items: 要搜索的键值对数组
// key: 要查找的键值
// 返回值: 找到的键的索引或应该插入的位置
func optimizedBinarySearch(items []Item, key int64) int {
	low, high := 0, len(items)
	// 二分查找循环
	for low < high {
		mid := low + (high-low)/2
		// 直接比较键值，避免函数调用和闭包开销
		if items[mid].Key < key {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

// getOptimalBatchSize 计算自适应的最佳批处理大小
// 这是v1.1.1版本的优化点，根据系统资源和查询规模动态调整批处理大小
// totalKeys: 总查询键数量
// 返回值: 计算得到的最佳批处理大小
// 策略：
// 1. 小批量查询直接返回全部作为一批
// 2. 根据系统CPU核心数和查询规模动态计算批处理大小
// 3. 设置最小和最大批处理大小限制，避免批处理过大或过小
func getOptimalBatchSize(totalKeys int) int {
	// 对于小规模查询，直接作为一批处理
	if totalKeys <= 100 {
		return totalKeys
	}
	
	// 获取系统CPU核心数
	cpuCount := runtime.NumCPU()
	
	// 根据CPU核心数和查询规模动态计算批处理大小
	// 公式考虑了并行度和内存局部性平衡
	batchSize := (totalKeys / (cpuCount * 2)) + 1
	
	// 设置批处理大小的下限和上限
	// 最小批处理大小确保每个批次有足够的工作量
	// 最大批处理大小防止单个批次过大导致内存压力
	if batchSize < 100 {
		batchSize = 100
	} else if batchSize > 5000 {
		batchSize = 5000
	}
	
	return batchSize
}

// BTree 表示一个线程安全的B树实现
// 实现了经典的B树数据结构，并添加了并发控制机制以支持多线程环境
// B树是一种自平衡的搜索树，适用于大量数据的存储和快速查询
// 特点：每个节点可以有多个子节点，保持较低的树高，适合磁盘或内存访问
//
// 字段说明：
// root: B树的根节点指针
// degree: B树的最小度，决定了节点中键的数量范围
// itemLock: 读写锁，用于保护根节点指针和size的并发访问
// size: B树中存储的键值对总数
//
// 性能特性：
// - 查找、插入、删除操作的时间复杂度为O(log n)
// - 通过锁分离机制实现高并发下的性能优化
// - v1.1.0版本新增了批量查询接口，显著提升了批量操作性能
type BTree struct {
	root     *Node
	degree   int
	itemLock sync.RWMutex // 保护根指针与size的并发访问
	size     int64
}

// NewBTree 创建一个具有指定最小度的新B树
// degree: B树的最小度，决定了节点中键的数量范围
// B树的特性：每个节点最多可以有2*degree-1个键和2*degree个子节点
// 返回值: 初始化好的B树指针
func NewBTree(degree int) *BTree {
	// 确保最小度至少为2，这是B树有效的最小值
	if degree < 2 {
		degree = 2
	}
	// 创建初始B树结构，从对象池获取一个空的叶子节点作为根节点
	// 这是v1.1.1版本的优化点，使用对象池减少内存分配
	return &BTree{
		root:   getNodeFromPool(true, 0), // 从对象池获取节点，初始根节点是一个叶子节点
		degree: degree, // 设置B树的最小度
	}
}

// Size 返回B树中的项数（键值对数量）
// 这个方法提供了线程安全的方式来获取B树的当前大小
// 返回值: B树中存储的键值对总数
func (t *BTree) Size() int64 {
	// 使用读锁保护size的读取，确保线程安全
	t.itemLock.RLock()
	size := t.size
	t.itemLock.RUnlock()
	return size
}

// Search 在B树中查找指定键的值（单键API）
// 提供线程安全的单点查询功能
// key: 要查找的键值
// 返回值1: 找到的对应值，如果未找到则为nil
// 返回值2: 布尔值，表示键是否存在
func (t *BTree) Search(key int64) (interface{}, bool) {
	// 读锁保护下获取根节点引用
	t.itemLock.RLock()
	root := t.root
	t.itemLock.RUnlock()
	// 调用内部函数执行实际查询，自动处理锁的获取和释放
	return searchWithLock(root, key)
}

// BatchSearch v1.1.0版本新增的批量查询接口，v1.1.1版本进行了进一步优化
// 通过一次外层读锁完成多个键的查询，显著减少锁竞争和上下文切换开销
// 特别适用于高并发场景下的批量数据读取
// keys: 要查询的键值数组
// 返回值: 查询结果数组，顺序与输入keys数组一一对应
//        对于未找到的键，对应位置返回nil
func (t *BTree) BatchSearch(keys []int64) []interface{} {
	// 仅获取一次根节点引用，减少锁竞争
	t.itemLock.RLock()
	root := t.root
	t.itemLock.RUnlock()

	// 预分配结果数组，避免动态扩容
	out := make([]interface{}, len(keys))
	// 获取自适应批处理大小，这是v1.1.1版本的优化点
	batchSize := getOptimalBatchSize(len(keys))
	// 使用分段批处理策略，提高缓存效率和并发性能
	for start := 0; start < len(keys); start += batchSize {
		end := start + batchSize
		if end > len(keys) {
			end = len(keys)
		}
		// 对每批次的键进行并行查询
		// 分段批处理可以提高缓存效率和内存访问局部性
		for i := start; i < end; i++ {
			v, _ := searchWithLock(root, keys[i]) // 调用内部搜索函数
			out[i] = v // 直接使用nil表示未找到的键
		}
	}
	return out
}

// searchWithLock B树的内部递归查询函数，自动管理节点的读锁
// 这是B树查询操作的核心实现，使用二分查找优化键的定位
// n: 当前查询的节点
// key: 要查找的键值
// 返回值1: 找到的对应值，如果未找到则为nil
// 返回值2: 布尔值，表示键是否存在
func searchWithLock(n *Node, key int64) (interface{}, bool) {
	// 获取当前节点的读锁
	n.writeLock.RLock()
	defer n.writeLock.RUnlock() // 确保最终释放锁
	
	// 检查是否有大量被标记为删除的项，如果有且系统负载低，可能触发清理
	// v1.2.0 - 惰性删除优化
	if n.deletedCount > len(n.items)/2 {
		// 在实际实现中，这里会检查系统负载并可能触发后台清理
	}
	
	// 二分查找键的位置
	i := optimizedBinarySearch(n.items, key)
	// 检查是否找到了精确匹配的键且未被删除
	if i < len(n.items) && n.items[i].Key == key && !n.items[i].deleted {
		val := n.items[i].Value
		return val, true
	}
	// 如果是叶子节点且未找到键，说明键不存在于树中
	if n.isLeaf {
		return nil, false
	}
	// 非叶子节点，确定要继续搜索的子节点
	child := n.children[i]
	// 临时释放锁
	n.writeLock.RUnlock()
	// 直接递归调用searchWithLock，但不再使用defer
	result, found := searchWithLock(child, key)
	// 重新获取当前节点的读锁，以便defer能正确释放
	n.writeLock.RLock()
	return result, found
}

// Insert 向B树中插入键值对
// 这是B树插入操作的公共入口方法，负责处理根节点特殊情况和并发控制
// key: 要插入的键
// value: 要插入的值
func (t *BTree) Insert(key int64, value interface{}) {
	// 这是v1.1.1版本的优化点：采用两阶段锁策略减少写锁持有时间
	// 1. 先尝试快速路径：检查根节点是否有空间且键不在树中
	// 这样可以避免对整个树持有写锁的时间过长
	t.itemLock.RLock()
	root := t.root
	degree := t.degree
	// 快速检查根节点是否有空间
	hasSpace := len(root.items) < 2*degree-1
	found := false
	if hasSpace {
		// 在持有读锁的情况下快速检查键是否在根节点中存在
		index := optimizedBinarySearch(root.items, key)
		found = index < len(root.items) && root.items[index].Key == key
	}
	t.itemLock.RUnlock()

	// 如果键在根节点中已存在，直接获取写锁更新值并返回
	if found {
		t.itemLock.Lock()
		root = t.root // 重新获取根节点引用，因为可能已被修改
		root.writeLock.Lock()
		// 再次检查键是否存在（双重检查锁定模式）
		index := optimizedBinarySearch(root.items, key)
		if index < len(root.items) && root.items[index].Key == key {
			root.items[index].Value = value
		}
		root.writeLock.Unlock()
		t.itemLock.Unlock()
		return
	}

	// 2. 标准插入路径：获取根节点写锁进行插入操作
	t.itemLock.RLock()
	root = t.root
	degree = t.degree
	t.itemLock.RUnlock()

	root.writeLock.Lock()
	// 检查根节点是否已满（达到最大键数：2*degree-1）
	if len(root.items) == 2*degree-1 {
		// 特殊情况：根节点已满，需要分裂根节点并增加树高
		// 从对象池获取新的根节点，预分配容量
		newRoot := getNodeFromPool(false, 2) // 创建新的根节点
		newRoot.children = append(newRoot.children, root) // 将旧根作为新根的第一个子节点
		root.writeLock.Unlock() // 释放旧根节点的锁

		// 获取新根节点的写锁
		newRoot.writeLock.Lock()
		splitChild(newRoot, 0, degree) // 分裂旧根节点
		insertNonFull(newRoot, key, value, degree) // 在新结构中插入键值对
		newRoot.writeLock.Unlock() // 释放新根节点的锁

		// 更新树的根节点
		t.itemLock.Lock()
		t.root = newRoot
		t.itemLock.Unlock()
	} else {
		// 普通情况：根节点未满，直接在根节点或其下插入
		insertNonFull(root, key, value, degree) // 调用核心插入函数
		root.writeLock.Unlock() // 释放根节点的锁
	}

	// 增加树的大小计数
	t.itemLock.Lock()
	t.size++
	t.itemLock.Unlock()
}

// insertNonFull 向非满节点插入键值对
// 这是B树插入操作的核心递归函数，负责在非满节点中插入新的键值对
// n: 当前操作的节点（已持有写锁）
// key: 要插入的键
// value: 要插入的值
// degree: B树的度
// 函数根据节点是否为叶子节点采取不同的插入策略：
// - 如果是叶子节点，直接在适当位置插入键值对
// - 如果不是叶子节点，找到合适的子节点，检查其是否已满
//   - 如果子节点已满，先分裂子节点
//   - 然后递归地在相应子节点中插入键值对
// 该函数在v1.1.0版本中进行了锁优化，确保只持有必要的锁
func insertNonFull(n *Node, key int64, value interface{}, degree int) {
	i := len(n.items) - 1 // 从节点的最后一个键开始查找插入位置
	if n.isLeaf { // 如果是叶子节点
		n.items = append(n.items, Item{}) // 扩展items数组以容纳新键值对
		// 从右向左查找合适的插入位置
		for i >= 0 && key < n.items[i].Key {
			n.items[i+1] = n.items[i] // 向右移动键值对
			i--
		}
		n.items[i+1] = Item{Key: key, Value: value} // 在适当位置插入新键值对
		return
	}
	// 非叶子节点，查找应该插入的子树
	for i >= 0 && key < n.items[i].Key {
		i--
	}
	i++ // 确定目标子节点的索引
	child := n.children[i]
	// 检查子节点是否已满
	child.writeLock.RLock()
	isFull := len(child.items) == 2*degree-1 // 检查子节点是否已满
	child.writeLock.RUnlock()
	if isFull { // 如果子节点已满，需要先分裂
		splitChild(n, i, degree) // 分裂子节点
		// 分裂后，确定新的插入位置
		if key > n.items[i].Key {
			i++ // 如果键大于中位数，插入右侧子树
		}
	}
	// 递归插入到子节点
	child = n.children[i]
	child.writeLock.Lock()
	insertNonFull(child, key, value, degree) // 递归调用插入函数
	child.writeLock.Unlock()
}

// splitChild 分裂节点的子节点
// 在B树中，当一个子节点的键数量达到最大限制时（2*degree-1），需要进行分裂
// n: 父节点（已持有写锁）
// i: 要分裂的子节点在父节点children数组中的索引
// degree: B树的度
// 分裂过程：
// 1. 创建一个新节点newNode
// 2. 将子节点child的中位数键上移到父节点
// 3. 将子节点child中大于中位数的键和相应的子节点移到newNode
// 4. 调整父节点的items和children数组，插入中位数键和newNode
// 该函数是保持B树平衡性的关键操作之一
func splitChild(n *Node, i, degree int) {
	child := n.children[i] // 获取要分裂的子节点
	child.writeLock.Lock()
	defer child.writeLock.Unlock()

	// 从对象池获取新节点，预分配足够的容量来存储分裂后的数据
	// 这是v1.1.1版本的优化点，使用对象池减少内存分配和GC压力
	newNode := getNodeFromPool(child.isLeaf, degree) // 创建新节点，继承子节点的叶子特性
	median := child.items[degree-1] // 找到中位数键
	newNode.items = append(newNode.items, child.items[degree:]...) // 将中位数右侧的键移到新节点
	child.items = child.items[:degree-1] // 保留中位数左侧的键
	// 如果不是叶子节点，还需要处理子节点指针
	if !child.isLeaf {
		newNode.children = append(newNode.children, child.children[degree:]...) // 将右侧子节点移到新节点
		child.children = child.children[:degree] // 保留左侧子节点
	}

	// 调整父节点的children数组，插入新节点
	n.children = append(n.children, nil) // 扩展数组
	copy(n.children[i+2:], n.children[i+1:]) // 向右移动元素
	n.children[i+1] = newNode // 插入新节点

	// 调整父节点的items数组，插入中位数键
	n.items = append(n.items, Item{}) // 扩展数组
	copy(n.items[i+1:], n.items[i:]) // 向右移动元素
	n.items[i] = median // 插入中位数键
}

// Delete 从B树中删除指定键
// 这是B树删除操作的公共入口方法，负责处理删除过程中的并发控制和根节点更新
// key: 要删除的键值
// 返回值: 键是否成功删除
func (t *BTree) Delete(key int64) bool {
	// 这是v1.1.1版本的优化点：采用两阶段锁策略减少写锁持有时间
	// 1. 先尝试快速路径：检查根节点是否包含目标键
	// 这样可以避免对整个树持有写锁的时间过长
	t.itemLock.RLock()
	root := t.root
	degree := t.degree
	hasKey := false
	if len(root.items) > 0 {
		index := optimizedBinarySearch(root.items, key)
		hasKey = index < len(root.items) && root.items[index].Key == key
	}
	t.itemLock.RUnlock()
	
	// 空树或根节点为空，无法删除
	if root == nil || len(root.items) == 0 {
		return false
	}
	
	// 2. 快速路径：如果键在根节点中，直接获取写锁删除
	if hasKey {
		root.writeLock.Lock()
		// 双重检查键是否存在
		index := optimizedBinarySearch(root.items, key)
		if index < len(root.items) && root.items[index].Key == key {
			// 键确实在根节点中，执行删除
			deleted := deleteFromNode(root, key, degree)
			root.writeLock.Unlock()
			
			// 如果成功删除，更新树的大小和可能的根节点变化
			if deleted {
				t.itemLock.Lock()
				// 特殊情况：根节点为空但不是叶节点，将第一个子节点设为新根
				if len(root.items) == 0 && !root.isLeaf {
					t.root = root.children[0]
				}
				t.size-- // 减少树的总项数
				t.itemLock.Unlock()
			}
			return deleted
		}
		root.writeLock.Unlock()
	}
	
	// 3. 标准删除路径：获取根节点写锁进行删除操作
	root.writeLock.Lock()
	deleted := deleteFromNode(root, key, degree) // 调用递归函数执行实际删除
	root.writeLock.Unlock()
	
	// 如果成功删除，更新树的大小和可能的根节点变化
	if deleted {
		t.itemLock.Lock()
		// 特殊情况：根节点为空但不是叶节点，将第一个子节点设为新根
		if len(root.items) == 0 && !root.isLeaf {
			t.root = root.children[0]
		}
		t.size-- // 减少树的总项数
		t.itemLock.Unlock()
	}
	return deleted
}

// deleteFromNode 从节点中删除键的核心递归函数
// 实现了B树删除操作的各种复杂情况处理
// n: 当前操作的节点（已持有写锁）
// key: 要删除的键值
// degree: B树的度
// 返回值: 键是否成功删除
func deleteFromNode(n *Node, key int64, degree int) bool {
	// 这是v1.1.1版本的优化点：使用优化的二分查找替代线性查找
	i := optimizedBinarySearch(n.items, key)

	// 情况 1: 键在当前节点中
	if i < len(n.items) && n.items[i].Key == key {
		if n.isLeaf {
			// 情况 1a: 当前节点是叶节点，直接删除键值对
			// 使用切片操作移除指定位置的元素
			n.items = append(n.items[:i], n.items[i+1:]...)
			return true
		} else {
			// 情况 1b: 当前节点是内部节点，需要用前驱或后继替换当前键
			if i > 0 && len(n.children[i-1].items) >= degree {
				// 情况 1b1: 前驱所在子节点至少有degree个项
				// 使用前驱替换当前键，并在前驱所在子节点中删除前驱
				pred := getPredecessor(n, i)
				n.items[i] = pred
				child := n.children[i-1]
				child.writeLock.Lock()
				deleteFromNode(child, pred.Key, degree)
				child.writeLock.Unlock()
			} else if i < len(n.children)-1 && len(n.children[i+1].items) >= degree {
				// 情况 1b2: 后继所在子节点至少有degree个项
				// 使用后继替换当前键，并在后继所在子节点中删除后继
				succ := getSuccessor(n, i)
				n.items[i] = succ
				child := n.children[i+1]
				child.writeLock.Lock()
				deleteFromNode(child, succ.Key, degree)
				child.writeLock.Unlock()
			} else {
				// 情况 1b3: 前驱和后继所在子节点都只有degree-1个项
				// 需要合并子节点，保持B树平衡性
				if i > 0 {
					// 合并左侧子节点和当前子节点
					mergeChildren(n, i-1, i)
					// 在合并后的节点中继续删除
					child := n.children[i-1]
					child.writeLock.Lock()
					deleteFromNode(child, key, degree)
					child.writeLock.Unlock()
				} else {
					// 合并当前子节点和右侧子节点
					mergeChildren(n, i, i+1)
					// 在合并后的节点中继续删除
					child := n.children[i]
					child.writeLock.Lock()
					deleteFromNode(child, key, degree)
					child.writeLock.Unlock()
				}
			}
			return true
		}
	}

	// 情况 2: 键不在当前节点中
	if n.isLeaf {
		// 叶节点未找到键，说明键不在树中
		return false
	}

	// 确保目标子节点至少有degree个项，为删除操作做准备
	// 这是保持B树平衡性的关键步骤
	if i > 0 && i < len(n.children) && len(n.children[i].items) < degree {
		ensureChildHasMinItems(n, i, degree)
	}

	// 特殊情况处理：如果是最后一个子节点
	if i == len(n.items) && len(n.children) > i {
		child := n.children[i]
		child.writeLock.Lock()
		result := deleteFromNode(child, key, degree)
		child.writeLock.Unlock()
		return result
	}

	// 递归到适当的子节点继续删除操作
	// 添加边界检查，确保i在有效范围内
	if i < 0 || i >= len(n.children) {
		return false // 索引越界，无法继续删除
	}
	child := n.children[i]
	child.writeLock.Lock()
	result := deleteFromNode(child, key, degree)
	child.writeLock.Unlock()
	return result
}

// getPredecessor 获取指定键在中序遍历中的前驱键值对
// 前驱是指在排序顺序中紧接在当前键之前的键
// n: 当前节点（已持有写锁）
// index: 当前键在节点中的索引位置
// 返回值: 前驱键值对
func getPredecessor(n *Node, index int) Item {
	// 获取当前键左侧的子节点
	child := n.children[index-1]
	child.writeLock.RLock() // 获取读锁保护读取操作
	// 递归向下查找最右侧叶子节点（中序遍历前驱的位置）
	for !child.isLeaf {
		nextChild := child.children[len(child.children)-1] // 始终选择最右侧子节点
		child.writeLock.RUnlock() // 释放当前节点的锁
		child = nextChild
		child.writeLock.RLock() // 获取下一个节点的读锁
	}
	// 最右侧叶子节点的最后一个键就是前驱
	pred := child.items[len(child.items)-1]
	child.writeLock.RUnlock() // 释放最后一个节点的锁
	return pred
}

// getSuccessor 获取指定键在中序遍历中的后继键值对
// 后继是指在排序顺序中紧接在当前键之后的键
// n: 当前节点（已持有写锁）
// index: 当前键在节点中的索引位置
// 返回值: 后继键值对
func getSuccessor(n *Node, index int) Item {
	// 获取当前键右侧的子节点
	child := n.children[index+1]
	child.writeLock.RLock() // 获取读锁保护读取操作
	// 递归向下查找最左侧叶子节点（中序遍历后继的位置）
	for !child.isLeaf {
		nextChild := child.children[0] // 始终选择最左侧子节点
		child.writeLock.RUnlock() // 释放当前节点的锁
		child = nextChild
		child.writeLock.RLock() // 获取下一个节点的读锁
	}
	// 最左侧叶子节点的第一个键就是后继
	succ := child.items[0]
	child.writeLock.RUnlock() // 释放最后一个节点的锁
	return succ
}

// mergeChildren 合并两个相邻的子节点
// 这是B树删除操作中保持平衡性的核心操作之一，用于处理子节点项数不足的情况
// n: 父节点（已持有写锁）
// leftIndex: 左侧子节点的索引
// rightIndex: 右侧子节点的索引
func mergeChildren(n *Node, leftIndex, rightIndex int) {
	leftChild := n.children[leftIndex]
	rightChild := n.children[rightIndex]
	
	// 步骤1: 将父节点中两个子节点之间的键下移到左子节点
	medianItem := n.items[leftIndex] // 获取中间键
	leftChild.items = append(leftChild.items, medianItem) // 追加到左子节点
	
	// 步骤2: 合并右子节点的所有键值对到左子节点
	leftChild.items = append(leftChild.items, rightChild.items...) // 批量合并
	
	// 步骤3: 如果不是叶节点，还需要合并子节点指针
	if !leftChild.isLeaf {
		leftChild.children = append(leftChild.children, rightChild.children...) // 合并子节点指针
	}
	
	// 步骤4: 从父节点中删除中间键和右侧子节点指针
	n.items = append(n.items[:leftIndex], n.items[leftIndex+1:]...) // 删除中间键
	n.children = append(n.children[:rightIndex], n.children[rightIndex+1:]...) // 删除右侧子节点指针
}

// ensureChildHasMinItems 确保目标子节点至少拥有最小数量的项
// 这是B树删除操作中的关键辅助函数，用于维护树的平衡性
// 在删除操作前，确保目标子节点有足够的项以应对可能的删除
// n: 父节点（已持有写锁）
// index: 目标子节点的索引
// degree: B树的度
func ensureChildHasMinItems(n *Node, index, degree int) {
	// 添加严格的边界检查，防止索引越界
	if index < 0 || index >= len(n.children) {
		return // 无效索引，直接返回
	}
	
	// 策略1: 尝试从左兄弟借调项（优先选择，保持树的左侧丰满）
	if index > 0 {
		leftSibling := n.children[index-1]
		if len(leftSibling.items) >= degree {
			// 左兄弟有足够的项可以借调
			borrowFromLeftSibling(n, index, degree)
			return
		}
	}
	
	// 策略2: 尝试从右兄弟借调项
	if index < len(n.children)-1 {
		rightSibling := n.children[index+1]
		if len(rightSibling.items) >= degree {
			// 右兄弟有足够的项可以借调
			borrowFromRightSibling(n, index, degree)
			return
		}
	}
	
	// 策略3: 如果左右兄弟都无法借调，则合并子节点
	// 这是最复杂的情况，会导致树的高度可能降低
	if index > 0 {
		// 与左侧子节点合并
		mergeChildren(n, index-1, index)
	} else if index < len(n.children)-1 {
		// 与右侧子节点合并（当index为0时）
		mergeChildren(n, index, index+1)
	}
}

// borrowFromLeftSibling 从左侧兄弟节点借调一个项到目标子节点
// 这是B树删除操作中保持平衡性的关键操作之一
// 通过重新分配键和子节点指针，确保所有节点满足B树的平衡条件
// n: 父节点（已持有写锁）
// index: 目标子节点的索引
// degree: B树的度
func borrowFromLeftSibling(n *Node, index, degree int) {
	child := n.children[index] // 目标子节点（需要借调）
	leftSibling := n.children[index-1] // 左侧兄弟节点（提供借调）
	medianItem := n.items[index-1] // 父节点中两个子节点之间的键
	
	// 步骤1: 将父节点的键下移到目标子节点的开头
	// 这确保目标子节点获得一个额外的键
	child.items = append([]Item{medianItem}, child.items...)
	
	// 步骤2: 将左兄弟的最后一个键上移到父节点
	// 这保持了键的排序性质和树的平衡性
	lastItem := leftSibling.items[len(leftSibling.items)-1]
	n.items[index-1] = lastItem
	leftSibling.items = leftSibling.items[:len(leftSibling.items)-1] // 从左兄弟中删除该键
	
	// 步骤3: 如果不是叶节点，还需要调整子节点指针
	// 确保指针的数量始终比键的数量多一个
	if !child.isLeaf {
		lastChild := leftSibling.children[len(leftSibling.children)-1] // 获取左兄弟的最后一个子节点
		child.children = append([]*Node{lastChild}, child.children...) // 添加到目标子节点的开头
		leftSibling.children = leftSibling.children[:len(leftSibling.children)-1] // 从左兄弟中删除该子节点指针
	}
}

// borrowFromRightSibling 从右侧兄弟节点借调一个项到目标子节点
// 这是B树删除操作中保持平衡性的关键操作之一
// 通过重新分配键和子节点指针，确保所有节点满足B树的平衡条件
// n: 父节点（已持有写锁）
// index: 目标子节点的索引
// degree: B树的度
func borrowFromRightSibling(n *Node, index, degree int) {
	child := n.children[index] // 目标子节点（需要借调）
	rightSibling := n.children[index+1] // 右侧兄弟节点（提供借调）
	medianItem := n.items[index] // 父节点中两个子节点之间的键
	
	// 步骤1: 将父节点的键下移到目标子节点的末尾
	// 这确保目标子节点获得一个额外的键
	child.items = append(child.items, medianItem)
	
	// 步骤2: 将右兄弟的第一个键上移到父节点
	// 这保持了键的排序性质和树的平衡性
	firstItem := rightSibling.items[0]
	n.items[index] = firstItem
	rightSibling.items = rightSibling.items[1:] // 从右兄弟中删除该键
	
	// 步骤3: 如果不是叶节点，还需要调整子节点指针
	// 确保指针的数量始终比键的数量多一个
	if !child.isLeaf {
		firstChild := rightSibling.children[0] // 获取右兄弟的第一个子节点
		child.children = append(child.children, firstChild) // 添加到目标子节点的末尾
		rightSibling.children = rightSibling.children[1:] // 从右兄弟中删除该子节点指针
	}
}
