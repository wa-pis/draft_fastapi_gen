//go:build !oapi

package main

import "net/http"

func selectedHandler(app *application) http.Handler { return app.handler() }
