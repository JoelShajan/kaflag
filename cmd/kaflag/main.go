package main

import (
	"os"

	"github.com/JoelShajan/kaflag/internal/app"
)

func main() { os.Exit(app.Run(os.Args[1:])) }
