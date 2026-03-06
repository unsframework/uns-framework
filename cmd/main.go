package main

import (
	"log"

	// Blank-import the function package so the init() runs
	_ "uns-framework"
	"github.com/functionkit/function-framework-go/funcframework"
)

func main() {
	if err := funcframework.Start(); err != nil {
		log.Fatalf("funcframework.Start: %v\n", err)
	}
}
