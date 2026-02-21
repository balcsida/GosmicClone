package main

import (
	"os"

	"github.com/GosmicClone/gosmicclone/cmd"
)

func main() {
	if err := cmd.Execute(); err != nil {
		os.Exit(1)
	}
}
