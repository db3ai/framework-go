package notes

import (
	"errors"
	"net/http"
	"unicode/utf16"

	"github.com/db3ai/framework-go/auth"
)

// resetPassword consumes an issued recovery token without granting a new session.
func (app *HTTP) resetPassword(w http.ResponseWriter, request *http.Request) {
	var input struct {
		Token    string `json:"token"`
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if !decode(w, request, &input) {
		return
	}
	length := len(utf16.Encode([]rune(input.Password)))
	if input.Token == "" || len(input.Token) > 256 || length < 12 || length > 128 ||
		len(utf16.Encode([]rune(input.Email))) > 255 {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	_, err := app.users.ResetPassword(request.Context(), auth.ResetPasswordInput{
		Token: input.Token, Email: input.Email, Password: input.Password,
	})
	if errors.Is(err, auth.ErrPasswordReset) {
		writeError(w, http.StatusBadRequest, "The password reset link is invalid or expired.")
		return
	}
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}
