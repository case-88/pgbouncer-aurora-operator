// The config-agent entrypoint shared by the init container and sidecar.
package main

import (
	"fmt"
	"os"
)

// main loads command configuration and runs the selected agent mode.
func main() {
	cfg, err := LoadConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := start(cfg); err != nil {
		os.Exit(1)
	}
}
