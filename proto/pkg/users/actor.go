package users

import "context"

type Actor struct {
	UserID   string `json:"user_id"`
	TenantID string `json:"tenant_id"`

	// CalledBy captures impersonation/delegation: if this Actor is acting on
	// behalf of another, CalledBy points to that parent Actor.
	CalledBy *Actor `json:"called_by,omitempty"`
}

// actorContextKey carries the Actor in a context.
type actorContextKey struct{}

// ContextWithActor returns a context carrying the actor, so resolvers and
// secret stores can resolve per-actor credentials from it.
func ContextWithActor(ctx context.Context, a Actor) context.Context {
	return context.WithValue(ctx, actorContextKey{}, a)
}

// ActorFrom returns the actor in the context, or the zero Actor.
func ActorFrom(ctx context.Context) Actor {
	if a, ok := ctx.Value(actorContextKey{}).(Actor); ok {
		return a
	}
	return Actor{}
}

// String names the actor for a secret key: the user id, which the env store
// uppercases into the variable prefix.
func (a Actor) String() string { return a.UserID }
