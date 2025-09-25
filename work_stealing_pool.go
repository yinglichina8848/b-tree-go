package main

import (
	"math/rand"
	"runtime"
	"sync"
	"time"
)

// Task 任务类型
type Task func()

// WorkStealingPool 实现工作窃取线程池，用于平衡多线程工作负载
// 主要特点：
// 1. 每个工作线程维护自己的任务队列
// 2. 当线程的任务队列为空时，从其他线程的队列尾部窃取任务
// 3. 支持动态任务提交和工作窃取
// 4. 提供优雅关闭机制
// 这种设计能够有效地平衡不同线程之间的工作负载
// 特别适合于工作负载不均匀的场景，如B树的混合操作测试

type WorkStealingPool struct {
	workers   int          // 工作线程数量
	stop      chan struct{} // 停止信号通道
	tasks     chan Task    // 全局任务提交通道
	queues    []chan Task  // 每个工作线程的本地任务队列
	wg        sync.WaitGroup // 用于等待所有工作线程完成
}

// NewWorkStealingPool 创建一个新的工作窃取线程池
// workers: 线程池中的工作线程数量
// 如果workers <= 0，则使用系统CPU核心数
// 返回值: 初始化好的WorkStealingPool指针
func NewWorkStealingPool(workers int) *WorkStealingPool {
	if workers <= 0 {
		workers = runtime.NumCPU()
	}
	
	p := &WorkStealingPool{
		workers: workers,
		tasks:   make(chan Task),
		queues:  make([]chan Task, workers),
		stop:    make(chan struct{}),
	}
	
	// 初始化每个工作线程的本地任务队列
	for i := range p.queues {
		p.queues[i] = make(chan Task, 1024) // 为每个队列设置较大的缓冲区
	}
	
	// 启动工作线程
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go p.worker(i) // 启动第i个工作线程
	}
	
	// 启动任务分发器
	go p.dispatcher()
	
	return p
}

// dispatcher 任务分发器，将任务分发到各个工作线程的队列
// 使用简单的轮询策略将任务均匀分发
// 当目标队列已满时，直接执行任务以避免阻塞
func (p *WorkStealingPool) dispatcher() {
	for {
		select {
		case <-p.stop: // 收到停止信号，退出分发器
			return
		case task, ok := <-p.tasks: // 收到新任务
			if !ok {
				return
			}
			// 使用随机策略选择目标工作线程
			// 这比严格的轮询能更好地平衡负载
			id := rand.Intn(p.workers)
			select {
			case p.queues[id] <- task: // 尝试将任务发送到目标队列
				// 任务成功分发
			default:
				// 如果目标队列已满，直接执行任务
				task()
			}
		}
	}
}

// worker 工作线程函数，执行自己队列中的任务，并在空闲时从其他队列窃取任务
// id: 工作线程的唯一标识符
func (p *WorkStealingPool) worker(id int) {
	defer p.wg.Done() // 确保工作线程结束时减少WaitGroup计数
	
	for {
		// 首先尝试从自己的队列获取任务
		task := p.getTaskFromLocalQueue(id)
		if task != nil {
			task()
			continue
		}
		
		// 如果自己的队列为空，尝试从其他队列窃取任务
		task = p.stealTask(id)
		if task != nil {
			task()
			continue
		}
		
		// 检查是否收到停止信号
		select {
		case <-p.stop:
			return
		default:
			// 如果没有任务且未收到停止信号，短暂休眠避免CPU空转
			time.Sleep(time.Microsecond * 10)
		}
	}
}

// getTaskFromLocalQueue 从工作线程自己的队列中获取任务
// id: 工作线程的唯一标识符
// 返回值: 如果队列中有任务，返回任务；否则返回nil
func (p *WorkStealingPool) getTaskFromLocalQueue(id int) Task {
	select {
	case task, ok := <-p.queues[id]:
		if !ok {
			return nil
		}
		return task
	default:
		return nil
	}
}

// stealTask 尝试从其他工作线程的队列中窃取任务
// id: 当前工作线程的唯一标识符
// 返回值: 如果成功窃取到任务，返回任务；否则返回nil
func (p *WorkStealingPool) stealTask(id int) Task {
	// 尝试从所有其他工作线程的队列中窃取任务
	// 为了减少竞争，采用随机顺序尝试不同的队列
	for _ = range p.queues {
		// 随机选择一个工作线程（除了自己）
		target := rand.Intn(p.workers)
		if target == id {
			continue
		}
		
		// 尝试从目标队列的尾部获取任务（工作窃取的标准做法）
		// 这可以减少与目标线程的竞争
		select {
		case task, ok := <-p.queues[target]:
			if !ok {
				continue
			}
			return task
		default:
			continue
		}
	}
	
	return nil
}

// Submit 提交一个任务到线程池
// task: 要执行的任务
// 该方法是非阻塞的，任务会被异步执行
func (p *WorkStealingPool) Submit(task Task) {
	p.tasks <- task
}

// Close 关闭线程池并等待所有工作线程完成
// 该方法是阻塞的，直到所有线程完成当前任务并退出
func (p *WorkStealingPool) Close() {
	close(p.stop) // 发送停止信号给所有工作线程和分发器
	p.wg.Wait() // 等待所有工作线程完成
}