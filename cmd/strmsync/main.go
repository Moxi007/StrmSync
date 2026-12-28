package main

import (
	"fmt"
	"os"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/plugin"
)

func main() {
	if err := pluginsdk.Serve(plugin.New()); err != nil {
		fmt.Fprintf(os.Stderr, "StrmSync plugin exited with error: %v\n", err)
		os.Exit(1)
	}
}
