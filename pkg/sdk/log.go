/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sdk

import (
	"io"
	"log"
	"os"
	"sync"
)

// logger writes to stderr; stdout is reserved for the Result.
var (
	loggerMu sync.RWMutex
	logger   = log.New(os.Stderr, "", log.LstdFlags|log.Lmsgprefix)
)

func currentLogger() *log.Logger {
	loggerMu.RLock()
	l := logger
	loggerMu.RUnlock()
	return l
}

// Logf logs a diagnostic message to stderr.
func Logf(format string, args ...any) {
	currentLogger().Printf(format, args...)
}

// Fatalf logs an error to stderr and exits with code 2, which the engine
// records as an Error run.
func Fatalf(format string, args ...any) {
	currentLogger().Printf(format, args...)
	os.Exit(2)
}

// ErrorOutput is the writer plugins should use for progress output. It is
// stderr; whatever is written there ends up in the CheckRun log tail.
func ErrorOutput() io.Writer {
	return os.Stderr
}

// SetLogger replaces the default stderr logger; mostly for tests.
func SetLogger(w io.Writer) {
	loggerMu.Lock()
	logger = log.New(w, "", log.LstdFlags|log.Lmsgprefix)
	loggerMu.Unlock()
}
