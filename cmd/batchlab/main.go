package main

import (
	"fmt"
	"io"
	"os"
)

const usage = `batchlab is a starter for the batch coordinator recovery experiment.

Usage:
  batchlab help       Show this help
  batchlab version    Show the development version

The batch pipeline, workers, WAL recovery, Raft, and experiments are not implemented.
`

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stdout, usage)
		return 0
	}
	if len(args) != 1 {
		fmt.Fprintln(stderr, "expected one command; run batchlab help")
		return 2
	}

	switch args[0] {
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usage)
	case "version", "--version":
		fmt.Fprintln(stdout, "batchlab dev (starter only)")
	default:
		fmt.Fprintf(stderr, "unknown command %q; run batchlab help\n", args[0])
		return 2
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}
