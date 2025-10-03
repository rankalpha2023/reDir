package main

import (
	"container/heap"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/spf13/cobra"
)

// 配置参数
type Config struct {
	SourceDir      string
	SourceString   string
	TargetString   string
	Trial          bool
	Verbose        bool
	ProducerWorkers int
	ConsumerWorkers int
}

// 目录项
type DirItem struct {
	Path   string
	Length int // 路径长度，用于排序
}

// 优先级队列（最大堆）
type PriorityQueue []*DirItem

func (pq PriorityQueue) Len() int { return len(pq) }

func (pq PriorityQueue) Less(i, j int) bool {
	return pq[i].Length > pq[j].Length // 长度大的优先
}

func (pq PriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
}

func (pq *PriorityQueue) Push(x interface{}) {
	item := x.(*DirItem)
	*pq = append(*pq, item)
}

func (pq *PriorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil // 避免内存泄漏
	*pq = old[0 : n-1]
	return item
}

// 生产者-消费者管理器
type Manager struct {
	config     *Config
	dirQueue   chan *DirItem
	wg         sync.WaitGroup
	mu         sync.Mutex
	processed  int
	renamed    int
	errors     int
}

func NewManager(config *Config) *Manager {
	return &Manager{
		config:   config,
		dirQueue: make(chan *DirItem, 1000), // 缓冲队列
	}
}

// 生产者工作函数
func (m *Manager) producerWorker(startPath string, results chan<- *DirItem, done chan<- bool) {
	defer func() {
		done <- true
	}()
	
	err := filepath.Walk(startPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			if m.config.Verbose {
				log.Printf("访问路径错误: %v", err)
			}
			return nil
		}
		
		if (startPath == path) {
		  return nil 
		}

		if !info.IsDir() {
			return nil
		}
		
		// 跳过隐藏目录及其所有子目录
		hidden, err := isHidden(path, info)
		if err != nil {
			if m.config.Verbose {
				log.Printf("检查路径 %s 隐藏属性时发生错误! %v", path, err)
			}
		}
		
		if hidden {
			if m.config.Verbose {
				log.Printf("跳过隐藏目录: %s\n", path)
			}
			return filepath.SkipDir
		}
		
		// 检查是否包含源字符串
		baseName := filepath.Base(path)
		if strings.Contains(baseName, m.config.SourceString) {
			length := utf8.RuneCountInString(path) // 使用字符数而非字节数
			item := &DirItem{
				Path:   path,
				Length: length,
			}
			
			results <- item
			
			if m.config.Verbose {
				log.Printf("发现待处理目录: %s (长度: %d)", path, length)
			}
		}
		
		return nil
	})
	
	if err != nil && m.config.Verbose {
		log.Printf("遍历目录错误: %v", err)
	}
}

// isHidden checks if a file or directory is hidden based on system attributes
func isHidden(path string, info os.FileInfo) (bool, error) {
	// Always skip current and parent directory entries
	name := info.Name()
	if name == "." || name == ".." {
		return false, nil
	}
	
	return isHiddenDir(path, info)
}

// 消费者工作函数
func (m *Manager) consumerWorker(id int) {
	defer m.wg.Done()
	
	for item := range m.dirQueue {
		m.processDirItem(item, id)
	}
}

// 处理单个目录项
func (m *Manager) processDirItem(item *DirItem, workerID int) {
	m.mu.Lock()
	m.processed++
	m.mu.Unlock()
	
	oldPath := item.Path
	dir := filepath.Dir(oldPath)
	oldName := filepath.Base(oldPath)
	
	// 替换字符串
	newName := strings.ReplaceAll(oldName, m.config.SourceString, m.config.TargetString)
	
	if oldName == newName {
		if m.config.Verbose {
			log.Printf("无需重命名: %s", oldPath)
		}
		return
	}
	
	newPath := filepath.Join(dir, newName)
	
	//if m.config.Verbose {
	//	log.Printf("准备重命名: %s -> %s", oldPath, newName)
	//}
	
	if m.config.Trial {
		log.Printf("[试验] 将重命名: %s -> %s", oldPath, newName)
		m.mu.Lock()
		m.renamed++
		m.mu.Unlock()
		return
	}
	
	// 执行重命名
	err := os.Rename(oldPath, newPath)
	if err != nil {
		log.Printf("重命名失败: %s -> %s, 错误: %v", oldPath, newName, err)
		m.mu.Lock()
		m.errors++
		m.mu.Unlock()
	} else {
		log.Printf("成功重命名: %s -> %s", oldPath, newName)
		m.mu.Lock()
		m.renamed++
		m.mu.Unlock()
	}
}

// 运行目录重命名过程
func (m *Manager) Run() error {
	log.Println("开始目录重命名过程...")
	log.Printf("源目录=%s\n", m.config.SourceDir)
	log.Printf("源字符串=%s\n", m.config.SourceString)
	log.Printf("目标字符串=%s\n", m.config.TargetString)
	log.Printf("试验模式=%v", m.config.Trial)
	log.Printf("工人数=%d", m.config.ConsumerWorkers)
	log.Printf("详细输出=%v", m.config.Verbose)
	log.Println("")
	
	// 验证源目录是否存在
	if _, err := os.Stat(m.config.SourceDir); os.IsNotExist(err) {
		return fmt.Errorf("源目录不存在: %s", m.config.SourceDir)
	}
	
	// 启动消费者
	m.wg.Add(m.config.ConsumerWorkers)
	for i := 0; i < m.config.ConsumerWorkers; i++ {
		go m.consumerWorker(i + 1)
	}
	
	// 启动生产者
	producerResults := make(chan *DirItem, 1000)
	producerDone := make(chan bool, m.config.ProducerWorkers)
	
	// 为每个生产者工人分配工作（这里简化处理，都从同一目录开始）
	for i := 0; i < m.config.ProducerWorkers; i++ {
		go m.producerWorker(m.config.SourceDir, producerResults, producerDone)
	}
	
	// 收集生产者结果并构建优先队列
	var allDirs []*DirItem
	
	// 等待所有生产者完成并收集结果
	go func() {
		completedProducers := 0
		for completedProducers < m.config.ProducerWorkers {
			select {
			case item := <-producerResults:
				allDirs = append(allDirs, item)
			case <-producerDone:
				completedProducers++
			}
		}
		
		close(producerResults)
		
		// 使用最大堆进行排序（按路径长度降序）
		pq := make(PriorityQueue, 0, len(allDirs))
		heap.Init(&pq)
		
		for _, item := range allDirs {
			heap.Push(&pq, item)
		}
		
		log.Printf("发现 %d 个待处理目录，开始处理...", len(allDirs))
		
		// 按顺序发送到处理队列
		for pq.Len() > 0 {
			item := heap.Pop(&pq).(*DirItem)
			m.dirQueue <- item
		}
		
		close(m.dirQueue)
	}()
	
	// 等待所有消费者完成
	m.wg.Wait()
	
	// 输出统计信息
	log.Println("\n=== 处理完成 ===")
	log.Printf("总处理目录数: %d", m.processed)
	log.Printf("成功重命名数: %d", m.renamed)
	log.Printf("错误数: %d", m.errors)
	
	if m.config.Trial {
		log.Println("注意：本次运行在试验模式下，未实际执行重命名操作")
	}
	
	return nil
}

var rootCmd = &cobra.Command{
	Use:   "reDir",
	Short: "批量重命名目录工具",
	Long: `批量重命名目录工具，支持递归处理目录，
排除隐藏目录，并按目录深度智能排序以避免冲突`,
	Run: func(cmd *cobra.Command, args []string) {
		runApp()
	},
}

var cfg Config

func init() {
	rootCmd.PersistentFlags().StringVarP(&cfg.SourceDir, "dir", "d", ".", "源目录路径")
	rootCmd.PersistentFlags().StringVarP(&cfg.SourceString, "from", "f", "", "要替换的源字符串")
	rootCmd.PersistentFlags().StringVarP(&cfg.TargetString, "to", "t", "", "替换成的目标字符串")
	rootCmd.PersistentFlags().BoolVarP(&cfg.Trial, "test", "T", false, "试验模式（不实际修改）")
	rootCmd.PersistentFlags().BoolVarP(&cfg.Verbose, "verbose", "v", false, "详细输出")
	rootCmd.PersistentFlags().IntVarP(&cfg.ConsumerWorkers, "workers", "w", 1, "消费者工人数")
}

func runApp() {
	// 参数验证
	if cfg.SourceString == "" {
		log.Fatal("必须指定要替换的源字符串（--from 参数）")
	}
	
	if cfg.TargetString == "" {
		log.Fatal("必须指定替换成的目标字符串（--to 参数）")
	}
	
	if cfg.ConsumerWorkers <= 0 {
		log.Fatal("消费者工人数必须大于0")
	}
	
	cfg.ProducerWorkers = 1

	// 确保源目录是绝对路径
	absSourceDir, err := filepath.Abs(cfg.SourceDir)
	if err != nil {
		log.Fatalf("无法获取源目录的绝对路径: %v", err)
	}
	cfg.SourceDir = absSourceDir
	
	manager := NewManager(&cfg)
	if err := manager.Run(); err != nil {
		log.Fatalf("运行失败: %v", err)
	}
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}