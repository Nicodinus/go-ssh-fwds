package main

import (
	"nicodinus/go-ssh-fwds/internal/app"
)

func main() {

	appInstance := app.Run()
	appInstance.Wait()

}
