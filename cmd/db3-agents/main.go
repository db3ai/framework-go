// db3-agents manages installed framework guidance in a Go application.
package main

import (
	"fmt"
	"os"

	"github.com/db3ai/framework-go/agentguide"
)

// main runs the scaffold without starting an application or looking up its providers.
func main() {
	if err := agentguide.Run(".", os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
