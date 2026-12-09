// Command foreman-job-git is the git entry point a fixed-render Job installs
// on the daemon's PATH. See internal/jobgit for the routing rule.
package main

import (
	"fmt"
	"os"

	"github.com/tsic404/foreman/internal/jobgit"
)

func main() {
	// The Job's init container writes the domain record through this binary:
	// the record is JSON, and a shell printf would have to escape the binding
	// values by hand.
	if len(os.Args) > 1 && os.Args[1] == "record" {
		if err := jobgit.WriteRecordFromEnv(os.Getenv); err != nil {
			fmt.Fprintf(os.Stderr, "foreman-job-git record: %v\n", err)
			os.Exit(1)
		}
		return
	}
	router := jobgit.FromEnv(os.Getenv)
	if err := router.Run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "foreman-job-git: %v\n", err)
		os.Exit(1)
	}
}
