package utils

import "time"

// Безопасный сброс таймера
func SafeTimerReset(t *time.Timer, d time.Duration, active bool) {
	if !t.Stop() && active {
		// Очистка возможного срабатывания
		select {
		case <-t.C:
		default:
		}
	}
	if active {
		t.Reset(d)
	}
}
