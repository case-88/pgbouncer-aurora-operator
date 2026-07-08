// The operator process. Option parsing lives in options.go and dependency
// assembly in bootstrap.go; this file only starts the program.
package main

import "os"

func main() {
	if err := run(parseFlags()); err != nil {
		os.Exit(1)
	}
}
