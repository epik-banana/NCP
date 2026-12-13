package main

import "github.com/rivo/tview"

func main() {
	app := tview.NewApplication()
	in := tview.NewInputField().SetLabel("Type: ")
	if err := app.SetRoot(in, true).Run(); err != nil {
		panic(err)
	}
}
