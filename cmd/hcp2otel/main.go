// Command hcp2otel is the entry point for the HCP Terraform exporter.
package main

import (
	"flag"
	"fmt"
	"os"
)

var version = "dev"

func main() {
	showVersion := flag.Bool("version", false, "print the build version")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if *showVersion {
		fmt.Println("hcp2otel", version)
		return
	}
	fmt.Fprintln(os.Stderr, "hcp2otel is under development. Collection is not available yet.")
	os.Exit(1)
}
