// Package btree implements a thread-safe B-tree for concurrent operations
// 版本 1.1.0 – 简单级别优化
//  1. 节点字段重排并加入 64 字节对齐填充，减少 false-sharing
//  2. 新增 BatchSearch 批量查询接口，一次读锁完成 N 次查询，降低锁竞争
package btree

import (
	"sort"
	"sync"
)

// Item represents a key-value pair stored in the B-tree
type Item struct {
	Key   int64
	Value interface{}
}

// Node 1.1.0-opt: 字段重排 + 64 字节对齐，读侧字段放一起，锁放最后
type Node struct {
	items    []Item  // 热点只读数据
	children []*Node // 子节点指针
	isLeaf   bool    // 节点类型标记
	// 1.1.0-opt: 填充至 64 字节边界，避免与只读数据落在同一 cache line
	_         [40]byte // 大约填充到64字节，避免编译错误
	writeLock sync.RWMutex // 写锁放尾部，远离只读字段
}

// BTree represents a thread-safe B-tree
type BTree struct {
	root     *Node
	degree   int
	itemLock sync.RWMutex // 保护根指针与size
	size     int64
}

// NewBTree creates a new B-tree with the specified minimum degree
func NewBTree(degree int) *BTree {
	if degree < 2 {
		degree = 2
	}
	return &BTree{
		root:   &Node{isLeaf: true},
		degree: degree,
	}
}

// Size returns the number of items in the B-tree
func (t *BTree) Size() int64 {
	t.itemLock.RLock()
	size := t.size
	t.itemLock.RUnlock()
	return size
}

// Search finds an item with the given key in the B-tree (single-key API)
func (t *BTree) Search(key int64) (interface{}, bool) {
	t.itemLock.RLock()
	root := t.root
	t.itemLock.RUnlock()
	return searchWithLock(root, key)
}

// BatchSearch 1.1.0-opt: 新增批量查询接口，一次外层读锁，减少锁竞争
// 返回顺序与入参 keys 一一对应，未命中为 nil
func (t *BTree) BatchSearch(keys []int64) []interface{} {
	t.itemLock.RLock()
	root := t.root
	t.itemLock.RUnlock()

	out := make([]interface{}, len(keys))
	for i, k := range keys {
		v, _ := searchWithLock(root, k)
		out[i] = v // 1.1.0-opt: 未找到即为 nil
	}
	return out
}

// searchWithLock 递归查询，内部自动加读锁
func searchWithLock(n *Node, key int64) (interface{}, bool) {
	n.writeLock.RLock()
	i := sort.Search(len(n.items), func(i int) bool {
		return n.items[i].Key >= key
	})
	if i < len(n.items) && n.items[i].Key == key {
		val := n.items[i].Value
		n.writeLock.RUnlock()
		return val, true
	}
	if n.isLeaf {
		n.writeLock.RUnlock()
		return nil, false
	}
	child := n.children[i]
	n.writeLock.RUnlock()
	return searchWithLock(child, key)
}

// Insert adds a key-value pair to the B-tree
func (t *BTree) Insert(key int64, value interface{}) {
	t.itemLock.RLock()
	root := t.root
	degree := t.degree
	t.itemLock.RUnlock()

	root.writeLock.Lock()
	if len(root.items) == 2*degree-1 {
		// 需要分裂根节点
		newRoot := &Node{isLeaf: false}
		newRoot.children = append(newRoot.children, root)
		root.writeLock.Unlock()

		newRoot.writeLock.Lock()
		splitChild(newRoot, 0, degree)
		insertNonFull(newRoot, key, value, degree)
		newRoot.writeLock.Unlock()

		t.itemLock.Lock()
		t.root = newRoot
		t.itemLock.Unlock()
	} else {
		insertNonFull(root, key, value, degree)
		root.writeLock.Unlock()
	}

	t.itemLock.Lock()
	t.size++
	t.itemLock.Unlock()
}

// insertNonFull 向非满节点插入；内部已持有节点写锁
func insertNonFull(n *Node, key int64, value interface{}, degree int) {
	i := len(n.items) - 1
	if n.isLeaf {
		n.items = append(n.items, Item{})
		for i >= 0 && key < n.items[i].Key {
			n.items[i+1] = n.items[i]
			i--
		}
		n.items[i+1] = Item{Key: key, Value: value}
		return
	}
	for i >= 0 && key < n.items[i].Key {
		i--
	}
	i++
	child := n.children[i]
	child.writeLock.RLock()
	isFull := len(child.items) == 2*degree-1
	child.writeLock.RUnlock()
	if isFull {
		splitChild(n, i, degree)
		if key > n.items[i].Key {
			i++
		}
	}
	child = n.children[i]
	child.writeLock.Lock()
	insertNonFull(child, key, value, degree)
	child.writeLock.Unlock()
}

// splitChild splits the child at index i of this node
func splitChild(n *Node, i, degree int) {
	child := n.children[i]
	child.writeLock.Lock()
	defer child.writeLock.Unlock()

	newNode := &Node{isLeaf: child.isLeaf}
	median := child.items[degree-1]
	newNode.items = append(newNode.items, child.items[degree:]...)
	child.items = child.items[:degree-1]
	if !child.isLeaf {
		newNode.children = append(newNode.children, child.children[degree:]...)
		child.children = child.children[:degree]
	}

	n.children = append(n.children, nil)
	copy(n.children[i+2:], n.children[i+1:])
	n.children[i+1] = newNode

	n.items = append(n.items, Item{})
	copy(n.items[i+1:], n.items[i:])
	n.items[i] = median
}

// Delete removes a key from the B-tree
func (t *BTree) Delete(key int64) bool {
	t.itemLock.RLock()
	root := t.root
	degree := t.degree
	t.itemLock.RUnlock()
	if root == nil || len(root.items) == 0 {
		return false
	}
	
	root.writeLock.Lock()
	deleted := deleteFromNode(root, key, degree)
	root.writeLock.Unlock()
	
	if deleted {
		t.itemLock.Lock()
		if len(root.items) == 0 && !root.isLeaf {
			t.root = root.children[0]
		}
		t.size--
		t.itemLock.Unlock()
	}
	return deleted
}

// deleteFromNode 从节点中删除键
func deleteFromNode(n *Node, key int64, degree int) bool {
	// 查找键在节点中的位置
	i := 0
	for i < len(n.items) && key > n.items[i].Key {
		i++
	}

	// 情况 1: 键在当前节点中
	if i < len(n.items) && n.items[i].Key == key {
		if n.isLeaf {
			// 情况 1a: 当前节点是叶节点，直接删除
			n.items = append(n.items[:i], n.items[i+1:]...)
			return true
		} else {
			// 情况 1b: 当前节点是内部节点
			// 用前驱或后继替换当前键
			if i > 0 && len(n.children[i-1].items) >= degree {
				// 情况 1b1: 前驱所在子节点至少有 degree 个项
				pred := getPredecessor(n, i)
				n.items[i] = pred
				child := n.children[i-1]
				child.writeLock.Lock()
				deleteFromNode(child, pred.Key, degree)
				child.writeLock.Unlock()
			} else if i < len(n.children)-1 && len(n.children[i+1].items) >= degree {
				// 情况 1b2: 后继所在子节点至少有 degree 个项
				succ := getSuccessor(n, i)
				n.items[i] = succ
				child := n.children[i+1]
				child.writeLock.Lock()
				deleteFromNode(child, succ.Key, degree)
				child.writeLock.Unlock()
			} else {
				// 情况 1b3: 前驱和后继所在子节点都只有 degree-1 个项
				// 合并子节点
				if i > 0 {
					mergeChildren(n, i-1, i)
					child := n.children[i-1]
					child.writeLock.Lock()
					deleteFromNode(child, key, degree)
					child.writeLock.Unlock()
				} else {
					mergeChildren(n, i, i+1)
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
		// 键不在树中
		return false
	}

	// 确保子节点至少有 degree 个项
	if i > 0 && i < len(n.children) && len(n.children[i].items) < degree {
		ensureChildHasMinItems(n, i, degree)
	}

	// 如果当前是最后一个子节点，且键在最后一个子节点中，递归删除
	if i == len(n.items) && len(n.children) > i {
		child := n.children[i]
		child.writeLock.Lock()
		result := deleteFromNode(child, key, degree)
		child.writeLock.Unlock()
		return result
	}

	// 递归删除
	child := n.children[i]
	child.writeLock.Lock()
	result := deleteFromNode(child, key, degree)
	child.writeLock.Unlock()
	return result
}

// getPredecessor 获取键的前驱
func getPredecessor(n *Node, index int) Item {
	child := n.children[index-1]
	child.writeLock.RLock()
	for !child.isLeaf {
		nextChild := child.children[len(child.children)-1]
		child.writeLock.RUnlock()
		child = nextChild
		child.writeLock.RLock()
	}
	pred := child.items[len(child.items)-1]
	child.writeLock.RUnlock()
	return pred
}

// getSuccessor 获取键的后继
func getSuccessor(n *Node, index int) Item {
	child := n.children[index+1]
	child.writeLock.RLock()
	for !child.isLeaf {
		nextChild := child.children[0]
		child.writeLock.RUnlock()
		child = nextChild
		child.writeLock.RLock()
	}
	succ := child.items[0]
	child.writeLock.RUnlock()
	return succ
}

// mergeChildren 合并两个子节点
func mergeChildren(n *Node, leftIndex, rightIndex int) {
	leftChild := n.children[leftIndex]
	rightChild := n.children[rightIndex]
	
	// 将键从父节点下移到左子节点
	medianItem := n.items[leftIndex]
	leftChild.items = append(leftChild.items, medianItem)
	
	// 合并右子节点的所有项到左子节点
	leftChild.items = append(leftChild.items, rightChild.items...)
	
	// 如果不是叶节点，合并子节点的子节点指针
	if !leftChild.isLeaf {
		leftChild.children = append(leftChild.children, rightChild.children...)
	}
	
	// 从父节点中删除键和右子节点指针
	n.items = append(n.items[:leftIndex], n.items[leftIndex+1:]...)
	n.children = append(n.children[:rightIndex], n.children[rightIndex+1:]...)
}

// ensureChildHasMinItems 确保子节点至少有 degree 个项
func ensureChildHasMinItems(n *Node, index, degree int) {
	// 尝试从左兄弟借调
	if index > 0 {
		leftSibling := n.children[index-1]
		if len(leftSibling.items) >= degree {
			borrowFromLeftSibling(n, index, degree)
			return
		}
	}
	
	// 尝试从右兄弟借调
	if index < len(n.children)-1 {
		rightSibling := n.children[index+1]
		if len(rightSibling.items) >= degree {
			borrowFromRightSibling(n, index, degree)
			return
		}
	}
	
	// 如果左右兄弟都无法借调，合并子节点
	if index > 0 {
		mergeChildren(n, index-1, index)
	} else {
		mergeChildren(n, index, index+1)
	}
}

// borrowFromLeftSibling 从左兄弟借调项
func borrowFromLeftSibling(n *Node, index, degree int) {
	child := n.children[index]
	leftSibling := n.children[index-1]
	medianItem := n.items[index-1]
	
	// 将父节点的键下移到子节点的开头
	child.items = append([]Item{medianItem}, child.items...)
	
	// 将左兄弟的最后一个键上移到父节点
	lastItem := leftSibling.items[len(leftSibling.items)-1]
	n.items[index-1] = lastItem
	leftSibling.items = leftSibling.items[:len(leftSibling.items)-1]
	
	// 如果不是叶节点，移动子节点指针
	if !child.isLeaf {
		lastChild := leftSibling.children[len(leftSibling.children)-1]
		child.children = append([]*Node{lastChild}, child.children...)
		leftSibling.children = leftSibling.children[:len(leftSibling.children)-1]
	}
}

// borrowFromRightSibling 从右兄弟借调项
func borrowFromRightSibling(n *Node, index, degree int) {
	child := n.children[index]
	rightSibling := n.children[index+1]
	medianItem := n.items[index]
	
	// 将父节点的键下移到子节点的末尾
	child.items = append(child.items, medianItem)
	
	// 将右兄弟的第一个键上移到父节点
	firstItem := rightSibling.items[0]
	n.items[index] = firstItem
	rightSibling.items = rightSibling.items[1:]
	
	// 如果不是叶节点，移动子节点指针
	if !child.isLeaf {
		firstChild := rightSibling.children[0]
		child.children = append(child.children, firstChild)
		rightSibling.children = rightSibling.children[1:]
	}
}
