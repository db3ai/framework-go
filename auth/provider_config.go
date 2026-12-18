package auth

import (
	"fmt"
	"maps"
	"slices"
)

// ProviderRegistry declares the login methods admitted by one application.
type ProviderRegistry map[string]ProviderConfig

// ProviderConfig selects a built-in configuration or an application-owned verifier.
// The registry key is the namespace persisted with the verified subject. An
// explicit driver at password owns sign-in proof for that namespace.
type ProviderConfig struct {
	// Disabled omits the registration without altering saved links.
	Disabled bool
	// Password configures the built-in password method. An empty entry named password enables the existing policy.
	Password *PasswordProviderConfig
	// Google configures ID-token verification using trusted audiences.
	Google *GoogleOptions
	// Driver supplies an application-owned verifier.
	Driver ProviderDriver
}

// PasswordProviderConfig controls password proof without changing the account store.
type PasswordProviderConfig struct {
	// Suspension is the failure policy. Nil disables failed-attempt tracking.
	Suspension *PasswordSuspensionOptions
}

// WithProviderRegistry replaces the enabled login methods on a copy of the service.
// Configuration is validated before the new service is returned. No accounts are changed.
func (service *Service) WithProviderRegistry(registry ProviderRegistry) (*Service, error) {
	configured := *service
	configured.providers = make(map[string]ProviderDriver, len(registry))
	configured.passwordDisabled = true
	for _, name := range slices.Sorted(maps.Keys(registry)) {
		entry := registry[name]
		if entry.Disabled {
			continue
		}
		if !providerName.MatchString(name) {
			return nil, ErrProviderUnavailable
		}
		if name == "password" && entry.Google == nil && entry.Driver == nil {
			configured.passwordDisabled = false
			if entry.Password != nil {
				next, err := configured.WithPasswordSuspension(entry.Password.Suspension)
				if err != nil {
					return nil, err
				}
				configured = *next
			}
			continue
		}
		driver, err := buildExternalProvider(name, entry)
		if err != nil {
			return nil, err
		}
		configured.providers[name] = driver
	}
	return &configured, nil
}

// buildExternalProvider validates one named proof driver without using account data.
func buildExternalProvider(name string, entry ProviderConfig) (ProviderDriver, error) {
	switch {
	case entry.Password == nil && entry.Driver == nil && entry.Google != nil:
		return NewGoogleAuthProvider(*entry.Google)
	case entry.Password == nil && entry.Google == nil && entry.Driver != nil:
		if identity := entry.Driver.Provider(); providerName.MatchString(identity) && (identity != "password" || name == "password") {
			return entry.Driver, nil
		}
	}
	return nil, fmt.Errorf("%w: invalid configuration for %q", ErrProviderUnavailable, name)
}

// ConfiguredProviders lists the enabled provider namespaces in sorted order.
func (service *Service) ConfiguredProviders() []string {
	names := make([]string, 0, len(service.providers)+1)
	for name := range service.providers {
		names = append(names, name)
	}
	if !service.passwordDisabled {
		names = append(names, "password")
	}
	slices.Sort(names)
	return names
}
