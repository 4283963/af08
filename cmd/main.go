package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/semaphore"

	"locker-control-system/internal/config"
	"locker-control-system/internal/gpio"
	"locker-control-system/internal/sensor"
)

type SystemState string

const (
	SystemStateIdle       SystemState = "idle"
	SystemStateReloading  SystemState = "reloading"
	SystemStateShutdown   SystemState = "shutdown"
)

type LockerSystem struct {
	configManager  *config.ConfigManager
	lockController *gpio.LockController
	sensorManager  *sensor.IRSensorManager
	currentConfig  *config.SystemConfig

	reloadSem     *semaphore.Weighted
	stateMu       sync.RWMutex
	systemState   SystemState
	reloadPending bool

	releaseChan   chan struct{}
	configMu      sync.RWMutex
}

func NewLockerSystem(configPath string) (*LockerSystem, error) {
	system := &LockerSystem{
		configManager:  config.NewConfigManager(configPath),
		lockController: gpio.NewLockController(),
		sensorManager:  sensor.NewIRSensorManager(),
		reloadSem:      semaphore.NewWeighted(1),
		systemState:    SystemStateIdle,
		releaseChan:    make(chan struct{}, 1),
	}

	if _, err := system.configManager.Load(); err != nil {
		return nil, fmt.Errorf("failed to load initial config: %w", err)
	}

	if err := system.configManager.Watch(system.onConfigChange); err != nil {
		return nil, fmt.Errorf("failed to start config watcher: %w", err)
	}

	return system, nil
}

func (ls *LockerSystem) getState() SystemState {
	ls.stateMu.RLock()
	defer ls.stateMu.RUnlock()
	return ls.systemState
}

func (ls *LockerSystem) setState(state SystemState) {
	ls.stateMu.Lock()
	defer ls.stateMu.Unlock()
	ls.systemState = state
}

func (ls *LockerSystem) isReloadPending() bool {
	ls.stateMu.RLock()
	defer ls.stateMu.RUnlock()
	return ls.reloadPending
}

func (ls *LockerSystem) setReloadPending(pending bool) {
	ls.stateMu.Lock()
	defer ls.stateMu.Unlock()
	ls.reloadPending = pending
}

func (ls *LockerSystem) getCurrentConfig() *config.SystemConfig {
	ls.configMu.RLock()
	defer ls.configMu.RUnlock()
	return ls.currentConfig
}

func (ls *LockerSystem) setCurrentConfig(cfg *config.SystemConfig) {
	ls.configMu.Lock()
	defer ls.configMu.Unlock()
	ls.currentConfig = cfg
}

func (ls *LockerSystem) onSensorDetected(lockerID int, detected sensor.ItemDetected) {
	status := "空"
	if detected {
		status = "有物品"
	}
	fmt.Printf("\n[检测] 柜格[%d]状态变化: %s\n", lockerID, status)
	ls.printStatus()
}

func (ls *LockerSystem) onConfigChange(newConfig *config.SystemConfig) {
	if ls.getState() == SystemStateShutdown {
		return
	}

	if ls.getState() == SystemStateReloading {
		fmt.Println("[系统] 检测到配置变化，但热加载正在进行中，已标记为待处理")
		ls.setReloadPending(true)
		return
	}

	if err := ls.reloadSem.Acquire(context.Background(), 1); err != nil {
		fmt.Printf("[系统] 获取信号量失败: %v\n", err)
		return
	}
	defer ls.reloadSem.Release(1)

	ls.safeReloadConfig(newConfig)

	for ls.isReloadPending() {
		ls.setReloadPending(false)
		latestConfig := ls.configManager.Get()
		fmt.Println("[系统] 处理待处理的配置变更...")
		ls.safeReloadConfig(latestConfig)
	}
}

func (ls *LockerSystem) safeReloadConfig(newConfig *config.SystemConfig) {
	ls.setState(SystemStateReloading)
	defer ls.setState(SystemStateIdle)

	fmt.Println("\n" + strings.Repeat("=", 60))
	fmt.Println("[系统] 开始安全热加载配置...")
	fmt.Println(strings.Repeat("=", 60))

	oldConfig := ls.getCurrentConfig()

	oldLockerMap := make(map[int]config.LockerConfig)
	if oldConfig != nil {
		for _, locker := range oldConfig.Lockers {
			oldLockerMap[locker.ID] = locker
		}
	}

	newLockerMap := make(map[int]config.LockerConfig)
	for _, locker := range newConfig.Lockers {
		newLockerMap[locker.ID] = locker
	}

	var toRemove []int
	var toAdd []config.LockerConfig

	for newID, newLocker := range newLockerMap {
		if oldLocker, exists := oldLockerMap[newID]; exists {
			if oldLocker.LockGpioPin != newLocker.LockGpioPin ||
				oldLocker.IrSensorPin != newLocker.IrSensorPin ||
				oldLocker.IrSensorFrequency != newLocker.IrSensorFrequency {
				toRemove = append(toRemove, newID)
				toAdd = append(toAdd, newLocker)
			}
		} else {
			toAdd = append(toAdd, newLocker)
		}
	}

	if oldConfig != nil {
		for oldID := range oldLockerMap {
			if _, exists := newLockerMap[oldID]; !exists {
				toRemove = append(toRemove, oldID)
			}
		}
	}

	if len(toRemove) > 0 {
		fmt.Printf("[阶段1] 释放 %d 个硬件端口...\n", len(toRemove))
		for _, lockerID := range toRemove {
			fmt.Printf("  [释放] 柜格[%d]\n", lockerID)
			ls.sensorManager.RemoveSensor(lockerID)
		}

		fmt.Println("[阶段1] 等待硬件释放确认...")
		time.Sleep(100 * time.Millisecond)

		select {
		case ls.releaseChan <- struct{}{}:
			fmt.Println("[阶段1] 硬件释放通道同步完成")
			<-ls.releaseChan
		default:
			fmt.Println("[阶段1] 硬件资源已释放")
		}
	}

	fmt.Println("[阶段2] 应用新配置到内存...")
	ls.setCurrentConfig(newConfig)

	fmt.Println("[阶段3] 初始化新硬件端口...")
	for _, locker := range toAdd {
		oldLocker, exists := oldLockerMap[locker.ID]
		if !exists {
			fmt.Printf("  [新增] 柜格[%d] %s (%s) GPIO锁:%d 红外:%d/%dms\n",
				locker.ID, locker.Name, locker.Size,
				locker.LockGpioPin, locker.IrSensorPin, locker.IrSensorFrequency)
		} else {
			fmt.Printf("  [重配] 柜格[%d] %s (%s) GPIO锁:%d->%d 红外:%d/%dms->%d/%dms\n",
				locker.ID, locker.Name, locker.Size,
				oldLocker.LockGpioPin, locker.LockGpioPin,
				oldLocker.IrSensorPin, oldLocker.IrSensorFrequency,
				locker.IrSensorPin, locker.IrSensorFrequency)
		}
		ls.lockController.ConfigurePin(locker.ID, locker.LockGpioPin)
		ls.lockController.ConfigureVoltage(locker.ID, locker.NormalVoltage, locker.BoostVoltage)
		ls.sensorManager.ConfigureSensor(locker.ID, locker.IrSensorPin, locker.IrSensorFrequency, ls.onSensorDetected)

		threshold := locker.StubbornThreshold
		if threshold <= 0 {
			threshold = 3
		}
		ls.sensorManager.ConfigureDoorBlockedCallback(locker.ID, threshold, ls.handleDoorBlocked)
	}

	for _, newLocker := range newConfig.Lockers {
		oldLocker, exists := oldLockerMap[newLocker.ID]
		if exists {
			needsReconfig := oldLocker.LockGpioPin == newLocker.LockGpioPin &&
				oldLocker.IrSensorPin == newLocker.IrSensorPin &&
				oldLocker.IrSensorFrequency == newLocker.IrSensorFrequency

			if needsReconfig {
				if oldLocker.Size != newLocker.Size {
					fmt.Printf("  [更新] 柜格[%d] 尺寸变更: %s -> %s\n",
						newLocker.ID, oldLocker.Size, newLocker.Size)
				}

				if oldLocker.NormalVoltage != newLocker.NormalVoltage ||
					oldLocker.BoostVoltage != newLocker.BoostVoltage {
					fmt.Printf("  [更新] 柜格[%d] 电压参数变更: 正常[%d->%d] 加强[%d->%d]\n",
						newLocker.ID,
						oldLocker.NormalVoltage, newLocker.NormalVoltage,
						oldLocker.BoostVoltage, newLocker.BoostVoltage)
					ls.lockController.UpdateVoltage(newLocker.ID, newLocker.NormalVoltage, newLocker.BoostVoltage)
				}

				if oldLocker.IsStubborn != newLocker.IsStubborn {
					if newLocker.IsStubborn {
						fmt.Printf("  [更新] 柜格[%d] 标记为顽固格口\n", newLocker.ID)
					} else {
						fmt.Printf("  [更新] 柜格[%d] 取消顽固格口标记\n", newLocker.ID)
					}
				}

				if oldLocker.StubbornThreshold != newLocker.StubbornThreshold {
					fmt.Printf("  [更新] 柜格[%d] 顽固阈值变更: %d -> %d\n",
						newLocker.ID, oldLocker.StubbornThreshold, newLocker.StubbornThreshold)
					ls.sensorManager.ConfigureDoorBlockedCallback(newLocker.ID, newLocker.StubbornThreshold, ls.handleDoorBlocked)
				}
			}
		}
	}

	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("[系统] 配置热加载安全完成！")
	fmt.Println(strings.Repeat("=", 60))

	ls.printStatus()
}

func (ls *LockerSystem) Initialize() {
	fmt.Println(strings.Repeat("=", 60))
	fmt.Println("小区快递柜控制系统启动中...")
	fmt.Println(strings.Repeat("=", 60))

	cfg := ls.configManager.Get()
	ls.setCurrentConfig(cfg)

	fmt.Printf("\n加载配置文件，共 %d 个柜格:\n\n", len(cfg.Lockers))

	for _, locker := range cfg.Lockers {
		ls.lockController.ConfigurePin(locker.ID, locker.LockGpioPin)
		ls.lockController.ConfigureVoltage(locker.ID, locker.NormalVoltage, locker.BoostVoltage)
		ls.sensorManager.ConfigureSensor(locker.ID, locker.IrSensorPin, locker.IrSensorFrequency, ls.onSensorDetected)

		threshold := locker.StubbornThreshold
		if threshold <= 0 {
			threshold = 3
		}
		ls.sensorManager.ConfigureDoorBlockedCallback(locker.ID, threshold, ls.handleDoorBlocked)
	}

	fmt.Println("\n" + strings.Repeat("-", 60))
	fmt.Println("系统初始化完成！监听配置文件变化中...")
	fmt.Println(strings.Repeat("-", 60) + "\n")

	ls.printStatus()
}

func (ls *LockerSystem) handleDoorBlocked(lockerID int, consecutiveFailures int) {
	fmt.Printf("\n" + strings.Repeat("⚠️", 30) + "\n")
	fmt.Printf("[警告] 柜格[%d] 连续 %d 次门锁检测失败，确认门未锁死！\n", lockerID, consecutiveFailures)
	fmt.Println(strings.Repeat("⚠️", 30) + "\n")

	cfg := ls.getCurrentConfig()
	var lockerCfg *config.LockerConfig
	for i := range cfg.Lockers {
		if cfg.Lockers[i].ID == lockerID {
			lockerCfg = &cfg.Lockers[i]
			break
		}
	}

	if lockerCfg == nil {
		fmt.Printf("[错误] 未找到柜格[%d]的配置\n", lockerID)
		return
	}

	fmt.Println("[系统] 开始执行顽固格口处理流程...")
	fmt.Printf("[系统] 步骤1: 热加载电压参数，准备加强脉冲电流 +20%%\n")

	boostVoltage := lockerCfg.BoostVoltage
	if boostVoltage == 0 {
		boostVoltage = lockerCfg.NormalVoltage * 120 / 100
	}
	ls.lockController.UpdateVoltage(lockerID, lockerCfg.NormalVoltage, boostVoltage)

	fmt.Printf("[系统] 步骤2: 调用锁控模块，施加加强电压 [%d] 强行弹开锁扣\n", boostVoltage)
	if err := ls.lockController.UnlockWithBoost(lockerID); err != nil {
		fmt.Printf("[错误] 强行弹开失败: %v\n", err)
		return
	}

	fmt.Println("[系统] 步骤3: 标记该格口为\"顽固格口\"，更新配置")

	lockerCfg.IsStubborn = true
	ls.setCurrentConfig(cfg)

	fmt.Println("\n" + strings.Repeat("🚨", 25))
	fmt.Println("  ╔══════════════════════════════════════════════════╗")
	fmt.Println("  ║           此门坏了，请换个格子投递！            ║")
	fmt.Println("  ║           THIS DOOR IS MALFUNCTIONING            ║")
	fmt.Println("  ║           PLEASE USE ANOTHER LOCKER              ║")
	fmt.Println("  ╚══════════════════════════════════════════════════╝")
	fmt.Println(strings.Repeat("🚨", 25) + "\n")

	ls.printStatus()
}

func (ls *LockerSystem) SimulateDeliveryAndClose(lockerID int) {
	fmt.Printf("\n[模拟] 投递员关闭柜格[%d]的门...\n", lockerID)

	success := ls.sensorManager.CheckDoorLock(lockerID)
	if success {
		fmt.Printf("[模拟] 柜格[%d] 门已正常锁死 ✓\n", lockerID)
	} else {
		fmt.Printf("[模拟] 柜格[%d] 门锁检测失败，系统将自动处理...\n", lockerID)
	}
}

func (ls *LockerSystem) Shutdown() {
	ls.setState(SystemStateShutdown)
	fmt.Println("\n正在关闭系统...")

	if err := ls.reloadSem.Acquire(context.Background(), 1); err != nil {
		fmt.Printf("[警告] 获取信号量超时，强制关闭: %v\n", err)
	}

	ls.sensorManager.ClearAll()
	ls.lockController.ClearAll()
	ls.configManager.Stop()

	close(ls.releaseChan)
	fmt.Println("系统已安全关闭")
}

func (ls *LockerSystem) printStatus() {
	cfg := ls.getCurrentConfig()
	if cfg == nil {
		cfg = ls.configManager.Get()
	}
	lockStates := ls.lockController.GetAllStates()
	sensorStates := ls.sensorManager.GetAllStates()
	doorStates := ls.sensorManager.GetAllDoorStates()

	fmt.Println("\n" + strings.Repeat("-", 110))
	fmt.Printf("%-6s | %-12s | %-8s | %-10s | %-10s | %-10s | %-8s | %-8s | %-10s\n",
		"柜格ID", "名称", "尺寸", "锁状态", "物品状态", "GPIO针脚", "门状态", "顽固标记", "失败计数")
	fmt.Println(strings.Repeat("-", 110))

	for _, locker := range cfg.Lockers {
		size := locker.Size
		switch size {
		case "small":
			size = "小箱"
		case "medium":
			size = "中箱"
		case "large":
			size = "大箱"
		}

		lockState := "未知"
		if state, exists := lockStates[locker.ID]; exists {
			if state == gpio.LockStateLocked {
				lockState = "已锁定"
			} else {
				lockState = "已解锁"
			}
		}

		itemState := "未知"
		if state, exists := sensorStates[locker.ID]; exists {
			if state {
				itemState = "有物品"
			} else {
				itemState = "空"
			}
		}

		doorState := "未知"
		if state, exists := doorStates[locker.ID]; exists {
			switch state {
			case sensor.DoorStateClosed:
				doorState = "已关闭"
			case sensor.DoorStateOpen:
				doorState = "打开"
			case sensor.DoorStateBlocked:
				doorState = "卡住!"
			}
		}

		stubbornFlag := ""
		if locker.IsStubborn {
			stubbornFlag = "⚠️ 顽固"
		}

		failCount := ls.sensorManager.GetFailCounter(locker.ID)

		gpioInfo := fmt.Sprintf("锁:%d/红外:%d", locker.LockGpioPin, locker.IrSensorPin)

		fmt.Printf("%-6d | %-12s | %-8s | %-10s | %-10s | %-10s | %-8s | %-8s | %-10d\n",
			locker.ID, locker.Name, size, lockState, itemState, gpioInfo, doorState, stubbornFlag, failCount)
	}

	fmt.Println(strings.Repeat("-", 110))
	fmt.Printf("更新时间: %s\n\n", time.Now().Format("2006-01-02 15:04:05"))
}

func main() {
	system, err := NewLockerSystem("config.json")
	if err != nil {
		fmt.Printf("系统初始化失败: %v\n", err)
		os.Exit(1)
	}

	system.Initialize()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	deliveryTicker := time.NewTicker(8 * time.Second)
	defer deliveryTicker.Stop()

	deliveryCount := 0

	fmt.Println("\n[系统] 已启动模拟投递功能，每8秒模拟一次投递员关门操作...")
	fmt.Println("[系统] 按 Ctrl+C 退出系统\n")

	for {
		select {
		case <-sigChan:
			system.Shutdown()
			return
		case <-ticker.C:
			system.printStatus()
		case <-deliveryTicker.C:
			deliveryCount++
			targetLocker := (deliveryCount % 4) + 1
			fmt.Printf("\n===== 模拟投递 #%d 开始 =====\n", deliveryCount)
			system.SimulateDeliveryAndClose(targetLocker)
			fmt.Printf("===== 模拟投递 #%d 结束 =====\n", deliveryCount)
		}
	}
}
