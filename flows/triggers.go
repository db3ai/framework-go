package flows

import "context"

// TriggerError carries an HTTP status and a message safe for the caller.
type TriggerError struct {
	Status  int
	Message string
}

// Error returns the public message for a refused trigger request.
func (failure *TriggerError) Error() string { return failure.Message }

// findTrigger resolves one version 2 definition by name or stable ID.
func (service *Durable) findTrigger(ctx context.Context, flow, name, kind string) (Definition, Trigger, error) {
	if service.opts.ResolveFlow == nil {
		return Definition{}, Trigger{}, &TriggerError{404, "There is no such flow."}
	}
	definition, err := service.opts.ResolveFlow(ctx, flow)
	if err != nil || definition.SchemaVersion != 2 || (definition.Name != flow && definition.ID != flow) {
		return Definition{}, Trigger{}, &TriggerError{404, "There is no such flow."}
	}
	trigger, found := definition.Triggers[name]
	if !found || trigger.Type != kind {
		return Definition{}, Trigger{}, &TriggerError{404, "There is no such trigger."}
	}
	return definition, trigger, nil
}

// triggerSecret reads only an explicit secret reference through host settings.
func triggerSecret(value any, setting func(string) string) string {
	if name, valid := secretName(value, false); valid && setting != nil {
		return setting(name)
	}
	return ""
}
