package sensor

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type ItemDetected bool
type DoorState string

const (
	ItemPresent    ItemDetected = true
	ItemNotPresent ItemDetected = false

	DoorStateClosed  DoorState = "closed"
	DoorStateOpen    DoorState = "open"
	DoorStateBlocked DoorState = "blocked"
)

type IRSensor struct {
	lockerID          int
	pin               int
	frequency         int
	doorPin           int
	stopChan          chan struct{}
	state             ItemDetected
	doorState         DoorState
	mu                sync.RWMutex
	onDetected        func(lockerID int, detected ItemDetected)
	onDoorStateChange func(lockerID int, state DoorState)
}

type IRSensorManager struct {
	sensors            map[int]*IRSensor
	failCounters       map[int]int
	thresholds         map[int]int
	doorBlockedCallbacks map[int]func(lockerID int, consecutiveFailures int)
	mu                 sync.RWMutex
}

func NewIRSensorManager() *IRSensorManager {
	return &IRSensorManager{
		sensors:            make(map[int]*IRSensor),
		failCounters:       make(map[int]int),
		thresholds:         make(map[int]int),
		doorBlockedCallbacks: make(map[int]func(lockerID int, consecutiveFailures int)),
	}
}

func (sm *IRSensorManager) ConfigureSensor(lockerID int, pin int, frequency int, onDetected func(int, ItemDetected)) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sensor, exists := sm.sensors[lockerID]; exists {
		sensor.Stop()
	}

	sensor := &IRSensor{
		lockerID:   lockerID,
		pin:        pin,
		frequency:  frequency,
		stopChan:   make(chan struct{}),
		state:      ItemNotPresent,
		doorState:  DoorStateClosed,
		onDetected: onDetected,
	}

	sm.sensors[lockerID] = sensor
	sm.failCounters[lockerID] = 0

	if _, exists := sm.thresholds[lockerID]; !exists {
		sm.thresholds[lockerID] = 3
	}

	go sensor.Start()

	fmt.Printf("[红外] 传感器配置: 柜格[%d] -> GPIO[%d] 采样频率[%d]ms\n", lockerID, pin, frequency)
}

func (sm *IRSensorManager) ConfigureDoorStateCallback(lockerID int, callback func(lockerID int, state DoorState)) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sensor, exists := sm.sensors[lockerID]; exists {
		sensor.onDoorStateChange = callback
	}
}

func (sm *IRSensorManager) ConfigureDoorBlockedCallback(lockerID int, threshold int, callback func(lockerID int, consecutiveFailures int)) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.thresholds[lockerID] = threshold
	sm.doorBlockedCallbacks[lockerID] = callback
	fmt.Printf("[红外] 顽固格口检测配置: 柜格[%d] 阈值[%d]次\n", lockerID, threshold)
}

func (s *IRSensor) Start() {
	ticker := time.NewTicker(time.Duration(s.frequency) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			newState := ItemDetected(rand.Float32() > 0.7)
			newDoorState := DoorStateClosed

			if rand.Float32() > 0.9 {
				newDoorState = DoorStateBlocked
			} else if rand.Float32() > 0.8 {
				newDoorState = DoorStateOpen
			}

			s.mu.Lock()
			oldState := s.state
			oldDoorState := s.doorState
			s.state = newState
			s.doorState = newDoorState
			s.mu.Unlock()

			if oldState != newState && s.onDetected != nil {
				s.onDetected(s.lockerID, newState)
			}

			if oldDoorState != newDoorState && s.onDoorStateChange != nil {
				s.onDoorStateChange(s.lockerID, newDoorState)
			}
		}
	}
}

func (s *IRSensor) Stop() {
	close(s.stopChan)
}

func (sm *IRSensorManager) GetState(lockerID int) (ItemDetected, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	sensor, exists := sm.sensors[lockerID]
	if !exists {
		return ItemNotPresent, fmt.Errorf("sensor for locker %d not configured", lockerID)
	}

	sensor.mu.RLock()
	defer sensor.mu.RUnlock()

	return sensor.state, nil
}

func (sm *IRSensorManager) GetDoorState(lockerID int) (DoorState, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	sensor, exists := sm.sensors[lockerID]
	if !exists {
		return DoorStateOpen, fmt.Errorf("sensor for locker %d not configured", lockerID)
	}

	sensor.mu.RLock()
	defer sensor.mu.RUnlock()

	return sensor.doorState, nil
}

func (sm *IRSensorManager) CheckDoorLock(lockerID int) bool {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sensor, exists := sm.sensors[lockerID]
	if !exists {
		return false
	}

	sensor.mu.RLock()
	doorState := sensor.doorState
	sensor.mu.RUnlock()

	if doorState == DoorStateBlocked || doorState == DoorStateOpen {
		sm.failCounters[lockerID]++
		failCount := sm.failCounters[lockerID]
		threshold := sm.thresholds[lockerID]

		fmt.Printf("[红外] 柜格[%d] 门锁检测失败 (%d/%d)，门状态: %s\n",
			lockerID, failCount, threshold, doorState)

		if failCount >= threshold {
			if callback, exists := sm.doorBlockedCallbacks[lockerID]; exists {
				callback(lockerID, failCount)
			}
			sm.failCounters[lockerID] = 0
			return false
		}
	} else {
		sm.failCounters[lockerID] = 0
		fmt.Printf("[红外] 柜格[%d] 门锁检测通过，门已正常锁死\n", lockerID)
	}

	return doorState == DoorStateClosed
}

func (sm *IRSensorManager) ResetFailCounter(lockerID int) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.failCounters[lockerID] = 0
	fmt.Printf("[红外] 柜格[%d] 失败计数器已重置\n", lockerID)
}

func (sm *IRSensorManager) GetFailCounter(lockerID int) int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	return sm.failCounters[lockerID]
}

func (sm *IRSensorManager) ReconfigureSensor(lockerID int, newPin int, newFrequency int) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sensor, exists := sm.sensors[lockerID]; exists {
		sensor.Stop()
		onDetected := sensor.onDetected
		onDoorStateChange := sensor.onDoorStateChange

		newSensor := &IRSensor{
			lockerID:          lockerID,
			pin:               newPin,
			frequency:         newFrequency,
			stopChan:          make(chan struct{}),
			state:             ItemNotPresent,
			doorState:         DoorStateClosed,
			onDetected:        onDetected,
			onDoorStateChange: onDoorStateChange,
		}

		sm.sensors[lockerID] = newSensor
		go newSensor.Start()

		fmt.Printf("[红外] 重新配置: 柜格[%d] -> GPIO[%d] 采样频率[%d]ms\n", lockerID, newPin, newFrequency)
	}
}

func (sm *IRSensorManager) RemoveSensor(lockerID int) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sensor, exists := sm.sensors[lockerID]; exists {
		sensor.Stop()
		delete(sm.sensors, lockerID)
		delete(sm.failCounters, lockerID)
		delete(sm.thresholds, lockerID)
		delete(sm.doorBlockedCallbacks, lockerID)
		fmt.Printf("[红外] 移除传感器: 柜格[%d]\n", lockerID)
	}
}

func (sm *IRSensorManager) ClearAll() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for _, sensor := range sm.sensors {
		sensor.Stop()
	}

	sm.sensors = make(map[int]*IRSensor)
	sm.failCounters = make(map[int]int)
	sm.thresholds = make(map[int]int)
	sm.doorBlockedCallbacks = make(map[int]func(lockerID int, consecutiveFailures int))
}

func (sm *IRSensorManager) GetAllStates() map[int]ItemDetected {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	result := make(map[int]ItemDetected)
	for id, sensor := range sm.sensors {
		sensor.mu.RLock()
		result[id] = sensor.state
		sensor.mu.RUnlock()
	}
	return result
}

func (sm *IRSensorManager) GetAllDoorStates() map[int]DoorState {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	result := make(map[int]DoorState)
	for id, sensor := range sm.sensors {
		sensor.mu.RLock()
		result[id] = sensor.doorState
		sensor.mu.RUnlock()
	}
	return result
}
