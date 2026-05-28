package gpio

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

type LockState string

const (
	LockStateLocked   LockState = "locked"
	LockStateUnlocked LockState = "unlocked"
)

type LockController struct {
	lockStates    map[int]LockState
	pinMap        map[int]int
	voltageMap    map[int]int
	boostVoltageMap map[int]int
	mu            sync.RWMutex
}

func NewLockController() *LockController {
	return &LockController{
		lockStates:      make(map[int]LockState),
		pinMap:          make(map[int]int),
		voltageMap:      make(map[int]int),
		boostVoltageMap: make(map[int]int),
	}
}

func (lc *LockController) ConfigurePin(lockerID int, gpioPin int) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	lc.pinMap[lockerID] = gpioPin

	if _, exists := lc.lockStates[lockerID]; !exists {
		lc.lockStates[lockerID] = LockStateLocked
	}

	fmt.Printf("[GPIO] 锁控器配置: 柜格[%d] -> GPIO针脚[%d]\n", lockerID, gpioPin)
}

func (lc *LockController) ConfigureVoltage(lockerID int, normalVoltage int, boostVoltage int) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	lc.voltageMap[lockerID] = normalVoltage
	lc.boostVoltageMap[lockerID] = boostVoltage

	fmt.Printf("[GPIO] 电压配置: 柜格[%d] 正常电压[%d] 加强电压[%d]\n", lockerID, normalVoltage, boostVoltage)
}

func (lc *LockController) GetVoltage(lockerID int) (normal int, boost int, err error) {
	lc.mu.RLock()
	defer lc.mu.RUnlock()

	n, exists := lc.voltageMap[lockerID]
	if !exists {
		return 0, 0, fmt.Errorf("locker %d voltage not configured", lockerID)
	}

	b, exists := lc.boostVoltageMap[lockerID]
	if !exists {
		return 0, 0, fmt.Errorf("locker %d boost voltage not configured", lockerID)
	}

	return n, b, nil
}

func (lc *LockController) Unlock(lockerID int) error {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	pin, exists := lc.pinMap[lockerID]
	if !exists {
		return fmt.Errorf("locker %d not configured", lockerID)
	}

	voltage := lc.voltageMap[lockerID]
	if voltage == 0 {
		voltage = 100
	}

	lc.lockStates[lockerID] = LockStateUnlocked
	fmt.Printf("[GPIO] 开锁: 柜格[%d] GPIO[%d] 电压[%d] -> 解锁\n", lockerID, pin, voltage)

	return nil
}

func (lc *LockController) UnlockWithBoost(lockerID int) error {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	pin, exists := lc.pinMap[lockerID]
	if !exists {
		return fmt.Errorf("locker %d not configured", lockerID)
	}

	boostVoltage := lc.boostVoltageMap[lockerID]
	if boostVoltage == 0 {
		boostVoltage = 120
	}

	lc.lockStates[lockerID] = LockStateUnlocked

	fmt.Printf("\n" + strings.Repeat("*", 60) + "\n")
	fmt.Printf("[GPIO] 🔊 强行弹开! 柜格[%d] GPIO[%d] 加强电压[%d] (+20%%)\n", lockerID, pin, boostVoltage)
	fmt.Printf("[GPIO] 💥 啪! 锁扣已释放\n")
	fmt.Printf(strings.Repeat("*", 60) + "\n\n")

	time.Sleep(200 * time.Millisecond)

	return nil
}

func (lc *LockController) Lock(lockerID int) error {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	pin, exists := lc.pinMap[lockerID]
	if !exists {
		return fmt.Errorf("locker %d not configured", lockerID)
	}

	lc.lockStates[lockerID] = LockStateLocked
	fmt.Printf("[GPIO] 闭锁: 柜格[%d] GPIO[%d] -> 锁定\n", lockerID, pin)

	return nil
}

func (lc *LockController) GetState(lockerID int) (LockState, error) {
	lc.mu.RLock()
	defer lc.mu.RUnlock()

	state, exists := lc.lockStates[lockerID]
	if !exists {
		return "", fmt.Errorf("locker %d not configured", lockerID)
	}

	return state, nil
}

func (lc *LockController) Reconfigure(oldLockerID, newLockerID, newGpioPin int) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	if _, exists := lc.pinMap[oldLockerID]; exists {
		delete(lc.pinMap, oldLockerID)
		delete(lc.lockStates, oldLockerID)
	}

	lc.pinMap[newLockerID] = newGpioPin
	lc.lockStates[newLockerID] = LockStateLocked

	fmt.Printf("[GPIO] 重新映射: 柜格[%d] -> GPIO针脚[%d]\n", newLockerID, newGpioPin)
}

func (lc *LockController) UpdateVoltage(lockerID int, normalVoltage int, boostVoltage int) {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	lc.voltageMap[lockerID] = normalVoltage
	lc.boostVoltageMap[lockerID] = boostVoltage

	fmt.Printf("[GPIO] 电压参数热更新: 柜格[%d] 正常[%d]->[%d] 加强[%d]->[%d]\n",
		lockerID,
		lc.voltageMap[lockerID], normalVoltage,
		lc.boostVoltageMap[lockerID], boostVoltage)
}

func (lc *LockController) ClearAll() {
	lc.mu.Lock()
	defer lc.mu.Unlock()

	lc.lockStates = make(map[int]LockState)
	lc.pinMap = make(map[int]int)
	lc.voltageMap = make(map[int]int)
	lc.boostVoltageMap = make(map[int]int)
}

func (lc *LockController) GetAllStates() map[int]LockState {
	lc.mu.RLock()
	defer lc.mu.RUnlock()

	result := make(map[int]LockState)
	for k, v := range lc.lockStates {
		result[k] = v
	}
	return result
}
