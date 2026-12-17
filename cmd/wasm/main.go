//go:build js && wasm

// Command wasm runs the simulator in the browser. It exposes one function,
// paylaneRun(configJSON) -> reportJSON, so the live site runs the real engine.
package main

import (
	"encoding/json"
	"syscall/js"

	"github.com/muin-s/paylane/sim"
)

func main() {
	js.Global().Set("paylaneRun", js.FuncOf(func(_ js.Value, args []js.Value) any {
		c := sim.Defaults
		if len(args) > 0 && args[0].Type() == js.TypeString {
			if err := json.Unmarshal([]byte(args[0].String()), &c); err != nil {
				return `{"error":"invalid config"}`
			}
		}
		out, err := json.Marshal(sim.Run(c))
		if err != nil {
			return `{"error":"could not encode report"}`
		}
		return string(out)
	}))
	js.Global().Call("dispatchEvent", js.Global().Get("Event").New("paylane-ready"))
	select {}
}
