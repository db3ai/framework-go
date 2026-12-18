package auth

import (
	"context"
	"errors"

	"github.com/db3ai/framework-go/requestcontext"
)

type authScopeKey struct{}

// authRequestScope shares verified bearers only within one service's application request.
type authRequestScope struct {
	owner   *Service
	bearers *requestcontext.Scope
}

// bearerCheck keeps a verified session or a normal rejected bearer.
type bearerCheck struct {
	session   AuthenticatedSession
	rejection error
}

// WithRequestScope starts a fresh bearer verification scope for one HTTP request.
// Use a new scope for each request and each independently authorized message.
func (service *Service) WithRequestScope(ctx context.Context) context.Context {
	return context.WithValue(ctx, authScopeKey{}, &authRequestScope{
		owner: service, bearers: requestcontext.New(nil),
	})
}

// requestScope finds a memo owned by this service and ignores other hosts' authentication data.
func (service *Service) requestScope(ctx context.Context) *authRequestScope {
	scope, _ := ctx.Value(authScopeKey{}).(*authRequestScope)
	if scope == nil || scope.owner != service {
		return nil
	}
	return scope
}

// authenticate reuses a verified bearer result and coalesces concurrent checks for the same digest.
func (scope *authRequestScope) authenticate(ctx context.Context, digest [32]byte) (AuthenticatedSession, error) {
	memo := requestcontext.Bind(ctx, scope.bearers)
	check, err := requestcontext.Remember(memo, string(digest[:]), func(context.Context) (bearerCheck, error) {
		session, err := scope.owner.verifySession(ctx, digest, 0)
		if errors.Is(err, ErrSession) {
			return bearerCheck{rejection: err}, nil
		}
		return bearerCheck{session: session}, err
	})
	if check.rejection != nil {
		return AuthenticatedSession{}, check.rejection
	}
	return check.session, err
}

// forgetRequestBearers discards memoized results after a committed credential change in this scope.
func (service *Service) forgetRequestBearers(ctx context.Context) {
	if scope := service.requestScope(ctx); scope != nil {
		scope.bearers.Clear()
	}
}
