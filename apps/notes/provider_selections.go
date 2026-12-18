package notes

import (
	"errors"
	"slices"

	"github.com/db3ai/framework-go/ai"
)

// ConfigureProviderSelections sets independent app-owned choices for direct summaries and the Notes assistant.
// Both the web host and worker apply the same settings when constructing the application.
func (app *HTTP) ConfigureProviderSelections(summary, assistant ai.ProviderSelection) error {
	if err := summary.Validate(); err != nil {
		return err
	}
	if err := assistant.Validate(); err != nil {
		return err
	}
	if app.agent == nil {
		return nil
	}
	if summary != nil || assistant != nil {
		chain, ok := app.agent.Provider.(*ai.ProviderChain)
		if !ok {
			return errors.New("Notes provider selections require configured provider connections")
		}
		selected, err := chain.WithSelection(assistant)
		if err != nil {
			return err
		}
		app.assistantProvider = selected
	}
	app.summaryProviders = slices.Clone(summary)
	return nil
}
