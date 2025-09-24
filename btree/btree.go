// Package btree implements a thread-safe B-tree for concurrent operations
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

// Node represents a node in the B-tree
type Node struct {
	items     []Item
	children  []*Node
	isLeaf    bool
	writeLock sync.RWMutex // Reader-writer lock for thread safety
}

// BTree represents a thread-safe B-tree
type BTree struct {
	root     *Node
	degree   int
	itemLock sync.RWMutex // Lock for root and statistics
	size     int64        // Total number of items in the tree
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

// Search finds an item with the given key in the B-tree
func (t *BTree) Search(key int64) (interface{}, bool) {
	t.itemLock.RLock()
	root := t.root
	t.itemLock.RUnlock()
	
	return searchWithLock(root, key)
}

// searchWithLock handles the locking and unlocking during search
func searchWithLock(n *Node, key int64) (interface{}, bool) {
	n.writeLock.RLock()
	
	// Binary search for the key
	i := sort.Search(len(n.items), func(i int) bool {
		return n.items[i].Key >= key
	})
	
	// Found the key
	if i < len(n.items) && n.items[i].Key == key {
		value := n.items[i].Value
		n.writeLock.RUnlock()
		return value, true
	}
	
	// If this is a leaf node and key not found
	if n.isLeaf {
		n.writeLock.RUnlock()
		return nil, false
	}
	
	// Save child before unlocking current node
	child := n.children[i]
	
	// Unlock current node before recursively searching child
	n.writeLock.RUnlock()
	
	// Recursively search in the appropriate child
	return searchWithLock(child, key)
}

// Insert adds a new key-value pair to the B-tree
func (t *BTree) Insert(key int64, value interface{}) {
	t.itemLock.RLock()
	root := t.root
	degree := t.degree
	t.itemLock.RUnlock()
	
	// 采用两阶段锁策略，避免死锁
	root.writeLock.Lock()
	if len(root.items) == 2*degree-1 {
		// 需要分裂根节点
		newRoot := &Node{isLeaf: false}
		newRoot.children = append(newRoot.children, root)
		// 在根节点外进行分裂操作，避免持有锁时创建新节点
		root.writeLock.Unlock()
		
		// 分裂子节点
		newRoot.writeLock.Lock()
		splitChild(newRoot, 0, degree)
		// 插入新项到适当的子节点
		insertNonFull(newRoot, key, value, degree)
		newRoot.writeLock.Unlock()
		
		// 更新根节点
	t.itemLock.Lock()
	t.root = newRoot
	t.itemLock.Unlock()
	} else {
		// 直接插入到非满的根节点
		insertNonFull(root, key, value, degree)
		root.writeLock.Unlock()
	}
	
	// 增加计数
	t.itemLock.Lock()
	t.size++
	t.itemLock.Unlock()
}

// insertNonFull inserts a key-value pair into a node that is not full
func insertNonFull(n *Node, key int64, value interface{}, degree int) {
	i := len(n.items) - 1
	
	// 如果是叶节点，直接插入
	if n.isLeaf {
		n.items = append(n.items, Item{})
		for i >= 0 && key < n.items[i].Key {
			n.items[i+1] = n.items[i]
			i--
		}
		n.items[i+1] = Item{Key: key, Value: value}
	} else {
		// 找到合适的子节点
		for i >= 0 && key < n.items[i].Key {
			i--
		}
		i++
		
		// 检查子节点是否满
		child := n.children[i]
		child.writeLock.RLock()
		isFull := len(child.items) == 2*degree-1
		child.writeLock.RUnlock()
		
		if isFull {
			// 子节点已满，需要分裂
			splitChild(n, i, degree)
			// 确定插入到哪个子节点
			if key > n.items[i].Key {
				i++
			}
		}
		
		// 获取子节点锁并递归插入
		child = n.children[i]
		child.writeLock.Lock()
		insertNonFull(child, key, value, degree)
		child.writeLock.Unlock()
	}
}

// splitChild splits the child at index i of this node
func splitChild(n *Node, i, degree int) {
	// 获取子节点
	child := n.children[i]
	child.writeLock.Lock()
	
	// 创建新节点存储右半部分
	newNode := &Node{isLeaf: child.isLeaf}
	
	// 移动右半部分项到新节点
	median := child.items[degree-1]
	newNode.items = append(newNode.items, child.items[degree:]...)
	child.items = child.items[:degree-1]
	
	// 如果不是叶节点，移动相应的子节点
	if !child.isLeaf {
		newNode.children = append(newNode.children, child.children[degree:]...)
		child.children = child.children[:degree]
	}
	
	// 将中位数项和新节点插入到父节点
	n.children = append(n.children, nil)
	copy(n.children[i+2:], n.children[i+1:])
	n.children[i+1] = newNode
	
	n.items = append(n.items, Item{})
	copy(n.items[i+1:], n.items[i:])
	n.items[i] = median
	
	// 释放子节点锁
	child.writeLock.Unlock()
}

// Delete removes a key from the B-tree
func (t *BTree) Delete(key int64) bool {
	t.itemLock.RLock()
	root := t.root
	t.itemLock.RUnlock()
	
	if root == nil || len(root.items) == 0 {
		return false
	}
	
	// Delete the key
	deleted := root.delete(key, t.degree)
	
	// If the root has no items and is not a leaf, make its first child the new root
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

// delete removes a key from the subtree rooted at this node
func (n *Node) delete(key int64, degree int) bool {
	n.writeLock.Lock()
	defer n.writeLock.Unlock()
	
	i := 0
	for i < len(n.items) && key > n.items[i].Key {
		i++
	}
	
	// Case 1: Key is in this node
	if i < len(n.items) && key == n.items[i].Key {
		if n.isLeaf {
			// Case 1a: Node is a leaf - simply remove the key
			n.items = append(n.items[:i], n.items[i+1:]...)
		} else {
			// Case 1b: Node is an internal node
			// Case 1b1: Predecessor in left child with at least degree items
			if len(n.children[i].items) >= degree {
				// Find predecessor
				pred := n.getPredecessor(i)
				n.items[i] = pred
				// Delete predecessor from left child
				n.children[i].delete(pred.Key, degree)
			} else if len(n.children[i+1].items) >= degree {
				// Case 1b2: Successor in right child with at least degree items
				succ := n.getSuccessor(i)
				n.items[i] = succ
				// Delete successor from right child
				n.children[i+1].delete(succ.Key, degree)
			} else {
				// Case 1b3: Both children have less than degree items
				n.mergeChildren(i, degree)
				// Delete key from merged child
				n.children[i].delete(key, degree)
			}
		}
		return true
	}
	
	// Case 2: Key is not in this node
	if n.isLeaf {
		// Key not found
		return false
	}
	
	// Determine if the child where the key should be has at least degree items
	needMerge := i > len(n.children)-1
	if !needMerge {
		child := n.children[i]
		child.writeLock.RLock()
		needMerge = len(child.items) < degree
		child.writeLock.RUnlock()
	}
	
	// Case 2a: If the child where the key should be has less than degree items,
	// we need to ensure it has at least degree items before proceeding
	if needMerge {
		n.ensureChildHasMinItems(i, degree)
	}
	
	// If the last child has been merged, we need to go to i-1
	if i > len(n.children)-1 {
		i--
	}
	
	// Recursively delete from the appropriate child
	return n.children[i].delete(key, degree)
}

// getPredecessor returns the predecessor of the key at index i in this node
func (n *Node) getPredecessor(i int) Item {
	// This function is called with n already locked
	current := n.children[i]
	current.writeLock.RLock()
	for !current.isLeaf {
		current.writeLock.RUnlock()
		current = current.children[len(current.children)-1]
		current.writeLock.RLock()
	}
	item := current.items[len(current.items)-1]
	current.writeLock.RUnlock()
	return item
}

// getSuccessor returns the successor of the key at index i in this node
func (n *Node) getSuccessor(i int) Item {
	// This function is called with n already locked
	current := n.children[i+1]
	current.writeLock.RLock()
	for !current.isLeaf {
		current.writeLock.RUnlock()
		current = current.children[0]
		current.writeLock.RLock()
	}
	item := current.items[0]
	current.writeLock.RUnlock()
	return item
}

// mergeChildren merges the child at index i with the child at index i+1
func (n *Node) mergeChildren(i, degree int) {
	// This function is called with n already locked
	leftChild := n.children[i]
	rightChild := n.children[i+1]
	
	leftChild.writeLock.Lock()
	rightChild.writeLock.Lock()
	defer leftChild.writeLock.Unlock()
	defer rightChild.writeLock.Unlock()
	
	// Move the median key from this node to the left child
	leftChild.items = append(leftChild.items, n.items[i])
	
	// Move all items from the right child to the left child
	leftChild.items = append(leftChild.items, rightChild.items...)
	
	// If they are not leaves, move all children from the right child to the left child
	if !leftChild.isLeaf {
		leftChild.children = append(leftChild.children, rightChild.children...)
	}
	
	// Remove the median key from this node
	n.items = append(n.items[:i], n.items[i+1:]...)
	
	// Remove the right child from this node
	n.children = append(n.children[:i+1], n.children[i+2:]...)
}

// ensureChildHasMinItems ensures that the child at index i has at least degree items
func (n *Node) ensureChildHasMinItems(i, degree int) {
	// This function is called with n already locked
	if i > 0 {
		// Try to borrow from the left sibling
		n.borrowFromLeftSibling(i, degree)
	} else if i < len(n.children)-1 {
		// Try to borrow from the right sibling
		n.borrowFromRightSibling(i, degree)
	} else {
		// Merge with the right sibling
		if i > 0 {
			n.mergeChildren(i-1, degree)
		} else {
			n.mergeChildren(i, degree)
		}
	}
}

// borrowFromLeftSibling borrows an item from the left sibling of the child at index i
func (n *Node) borrowFromLeftSibling(i, degree int) {
	// This function is called with n already locked
	child := n.children[i]
	sibling := n.children[i-1]
	
	child.writeLock.Lock()
	sibling.writeLock.Lock()
	defer child.writeLock.Unlock()
	defer sibling.writeLock.Unlock()
	
	// If sibling has enough items to borrow
	if len(sibling.items) >= degree {
		// Move the parent's key down to the child
		child.items = append([]Item{n.items[i-1]}, child.items...)
		
		// If not leaves, move the sibling's rightmost child to the child's leftmost
		if !child.isLeaf {
			rightmostChild := sibling.children[len(sibling.children)-1]
			sibling.children = sibling.children[:len(sibling.children)-1]
			child.children = append([]*Node{rightmostChild}, child.children...)
		}
		
		// Move the sibling's rightmost key up to the parent
		n.items[i-1] = sibling.items[len(sibling.items)-1]
		sibling.items = sibling.items[:len(sibling.items)-1]
	}
}

// borrowFromRightSibling borrows an item from the right sibling of the child at index i
func (n *Node) borrowFromRightSibling(i, degree int) {
	// This function is called with n already locked
	child := n.children[i]
	sibling := n.children[i+1]
	
	child.writeLock.Lock()
	sibling.writeLock.Lock()
	defer child.writeLock.Unlock()
	defer sibling.writeLock.Unlock()
	
	// If sibling has enough items to borrow
	if len(sibling.items) >= degree {
		// Move the parent's key down to the child
		child.items = append(child.items, n.items[i])
		
		// If not leaves, move the sibling's leftmost child to the child's rightmost
		if !child.isLeaf {
			leftmostChild := sibling.children[0]
			sibling.children = sibling.children[1:]
			child.children = append(child.children, leftmostChild)
		}
		
		// Move the sibling's leftmost key up to the parent
		n.items[i] = sibling.items[0]
		sibling.items = sibling.items[1:]
	}
}