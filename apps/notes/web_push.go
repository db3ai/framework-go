package notes

import (
	"errors"
	"net/http"
	"unicode/utf16"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/push"
	"github.com/db3ai/framework-go/security"
)

const pushDevicesPath = "/api/push/devices"

// ConfigureWebPush enables browser enrollment and notification jobs with the app's stable key.
func (app *HTTP) ConfigureWebPush(cipher *security.Encryption, options push.Options) error {
	if cipher == nil || app.webPush != nil {
		return errors.New("Notes Web Push requires one configured APP_KEY")
	}
	options.AppOrigin = app.origin
	browser, err := push.New(app.pool, cipher, options)
	if err != nil {
		return err
	}
	return app.configureNotificationDrivers(app.notificationSender, browser)
}

// mountWebPushDevices binds subscription changes to the authenticated account.
func (app *HTTP) mountWebPushDevices(mux *http.ServeMux) {
	mux.HandleFunc("GET "+pushDevicesPath, app.requireUser(app.listPushDevices))
	mux.HandleFunc("POST "+pushDevicesPath, app.requireUser(app.savePushDevice))
	mux.HandleFunc("DELETE "+pushDevicesPath, app.requireUser(app.removePushDevice))
}

// listPushDevices returns the public VAPID key and safe device metadata for the caller.
func (app *HTTP) listPushDevices(w http.ResponseWriter, request *http.Request, user auth.User) {
	devices, err := app.webPush.Devices(request.Context(), user.ID)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"publicKey": app.webPush.PublicKey(), "devices": devices})
}

// savePushDevice accepts a browser subscription without exposing its delivery credentials.
func (app *HTTP) savePushDevice(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		Subscription struct {
			push.Subscription
			ExpirationTime *float64 `json:"expirationTime"`
		} `json:"subscription"`
		Label string `json:"label"`
	}
	if !readJSON(w, request, &input, 12<<10) || len(utf16.Encode([]rune(input.Label))) > 120 {
		writeError(w, http.StatusBadRequest, "Invalid push subscription.")
		return
	}
	device, err := app.webPush.Subscribe(request.Context(), user.ID, input.Subscription.Subscription, input.Label)
	switch {
	case errors.Is(err, push.ErrInvalid):
		writeError(w, http.StatusBadRequest, "Invalid push subscription.")
	case err != nil:
		report(w, err)
	default:
		reply(w, http.StatusCreated, map[string]push.Device{"device": device})
	}
}

// removePushDevice forgets the caller's subscription while preserving any other owner's record.
func (app *HTTP) removePushDevice(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		Endpoint string `json:"endpoint"`
	}
	if !readJSON(w, request, &input, 12<<10) || input.Endpoint == "" || len(utf16.Encode([]rune(input.Endpoint))) > 2048 {
		writeError(w, http.StatusBadRequest, "Invalid push subscription.")
		return
	}
	removed, err := app.webPush.Unsubscribe(request.Context(), user.ID, input.Endpoint)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"removed": removed})
}
