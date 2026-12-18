// db3-notes runs Notes using local disks and the core framework modules.
package main

import (
	"log"

	"github.com/db3ai/framework-go/apps/notes/launcher"
)

// main reports safe command-line errors.
func main() {
	if err := launcher.Run(nil); err != nil {
		log.Fatal(err)
	}
}
