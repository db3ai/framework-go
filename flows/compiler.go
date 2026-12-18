package flows

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/db"
)

var graphName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)

// ErrorExit is the built-in exit for a failed step's final attempt.
const ErrorExit = "error"

// Edge is a checked source, optional exit and target. An empty exit is the
// normal edge or a direct edge from input.
type Edge struct {
	From string
	Exit string
	To   string
}

// CompiledStep associates a source step with its evaluated block contracts
// and its dependencies in the checked graph.
type CompiledStep struct {
	Step
	Block     Block
	Sequence  int
	Outputs   Fields
	Exits     []string
	Incoming  []Edge
	Outgoing  []Edge
	Ancestors map[string]bool
}

// Graph holds checked steps in stable topological order with lookup by name.
type Graph struct {
	Definition Definition
	Steps      []*CompiledStep
	ByName     map[string]*CompiledStep
}

// Compiler checks v2 source graphs against the registered block metadata.
type Compiler struct{ blocks map[string]Block }

// NewCompiler installs the control and child-flow blocks plus app-defined
// blocks. Duplicate declarations cannot replace an existing block.
func NewCompiler(blocks ...Block) (*Compiler, error) {
	compiler := &Compiler{blocks: map[string]Block{}}
	for _, group := range [][]Block{systemBlocks(), blocks} {
		for _, block := range group {
			if _, exists := compiler.blocks[block.Type]; exists || strings.TrimSpace(block.Type) == "" {
				return nil, fmt.Errorf("invalid or duplicate flow block type %q", block.Type)
			}
			compiler.blocks[block.Type] = block
		}
	}
	return compiler, nil
}

// Compile checks shape, identities, dependencies and template references before
// returning a graph. A rejected graph does not return a runnable partial plan.
func (compiler *Compiler) Compile(definition Definition) (*Graph, error) {
	failure := &DefinitionError{}
	if definition.SchemaVersion != 2 {
		failure.add("schemaVersion", "expected schemaVersion 2")
	}
	if !db.ValidID(strings.ToUpper(definition.ID)) {
		failure.add("id", "flow id must be a ULID")
	}
	if !graphName.MatchString(definition.Name) {
		failure.add("name", "flow name must use lower case letters, digits and dashes")
	}
	checkFields(definition.Inputs, "inputs", failure)
	outputs := make(Fields, len(definition.Outputs))
	for name, output := range definition.Outputs {
		outputs[name] = output.Field
	}
	checkFields(outputs, "outputs", failure)
	if len(definition.Steps) == 0 {
		failure.add("steps", "a flow needs at least one step")
	}
	if definition.Edges == nil {
		failure.add("edges", "edges must be an array of [from, to] pairs")
	}

	steps := map[string]*CompiledStep{}
	names := make([]string, 0, len(definition.Steps))
	declared := map[string]bool{}
	for _, step := range definition.Steps {
		if declared[step.Name] {
			failure.add("steps."+step.Name, "step is declared twice")
			continue
		}
		declared[step.Name] = true
		if compiled := compiler.checkStep(step, failure); compiled != nil {
			steps[step.Name] = compiled
			names = append(names, step.Name)
		}
	}
	compiler.checkTriggers(definition.Triggers, failure)
	checkEdges(definition.Edges, steps, declared, failure)
	ordered := runOrder(names, steps)
	if len(ordered) < len(steps) && len(steps) == len(declared) {
		failure.add("edges", "a step depends on itself through a loop")
	}
	for _, step := range ordered {
		if len(step.Incoming) == 0 {
			failure.add("steps."+step.Name, "nothing leads to this step")
		}
		checkReferences("steps."+step.Name+".config", step.Config, definition.Inputs, steps, step.Ancestors, failure)
	}
	readable := make(map[string]bool, len(steps))
	for name := range steps {
		readable[name] = true
	}
	for name, output := range definition.Outputs {
		checkReferences("outputs."+name+".value", Values{"value": output.Value}, definition.Inputs, steps, readable, failure)
	}
	if len(failure.Issues) > 0 {
		return nil, failure
	}
	return &Graph{Definition: definition, Steps: ordered, ByName: steps}, nil
}

// checkStep validates one occurrence without resolving any values at compile time.
func (compiler *Compiler) checkStep(step Step, failure *DefinitionError) *CompiledStep {
	path := "steps." + step.Name
	switch step.Name {
	case "input", "env", "output", "outputs", "trigger", "request":
		failure.add(path, "step name is reserved")
	default:
		if !graphName.MatchString(step.Name) {
			failure.add(path, "invalid step name")
		}
	}
	block, found := compiler.blocks[step.Type]
	if !found || block.Kind == "trigger" {
		failure.add(path+".type", "step requires a registered non-trigger block")
		return nil
	}
	if block.Kind == "flow" && !graphName.MatchString(step.Flow) {
		failure.add(path+".flow", "name the child flow")
	}
	fields := make(Fields, len(block.Config)+len(block.Inputs))
	maps.Copy(fields, block.Config)
	maps.Copy(fields, block.Inputs)
	for _, name := range slices.Sorted(maps.Keys(step.Config)) {
		value := step.Config[name]
		field, found := fields[name]
		at := path + ".config." + name
		if !found && block.Kind != "flow" {
			failure.add(at, "setting is not declared by this block")
		} else if found && value != nil && !hasTemplate(value) && !matchesField(value, field) {
			failure.add(at, "expected "+field.Type)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		field := fields[name]
		if _, supplied := step.Config[name]; !supplied && field.Required && field.Default == nil {
			failure.add(path+".config."+name, "required setting is missing")
		}
	}
	exits, outputs := block.Exits, block.Outputs
	if block.ExitsFor != nil {
		var err error
		exits, err = block.ExitsFor(step.Config)
		if err != nil {
			failure.add(path+".config", err.Error())
		}
	}
	if block.OutputsFor != nil {
		var err error
		outputs, err = block.OutputsFor(step.Config)
		if err != nil {
			failure.add(path+".config", err.Error())
		}
	}
	if slices.Contains(exits, ErrorExit) {
		failure.add(path, "error is reserved for step failure")
	}
	return &CompiledStep{Step: step, Block: block, Outputs: outputs, Exits: exits}
}

// checkEdges preserves source edge order and groups connections by step.
func checkEdges(source [][]string, steps map[string]*CompiledStep, declared map[string]bool, failure *DefinitionError) {
	seen := map[[2]string]bool{}
	hasStart := false
	for index, pair := range source {
		path := fmt.Sprintf("edges[%d]", index)
		if len(pair) != 2 {
			failure.add(path, "edge must be a [from, to] pair")
			continue
		}
		key := [2]string{pair[0], pair[1]}
		if seen[key] {
			failure.add(path, "edge is listed twice")
		}
		seen[key] = true
		from, exit, named := strings.Cut(pair[0], ".")
		to := pair[1]
		if steps[to] == nil || (from != "input" && steps[from] == nil) {
			if !declared[to] || (from != "input" && !declared[from]) {
				failure.add(path, "edge refers to a missing step")
			}
			continue
		}
		if from == to {
			failure.add(path, "a step cannot lead to itself")
			continue
		}
		edge := Edge{From: from, Exit: exit, To: to}
		if from == "input" {
			hasStart = true
			if named {
				failure.add(path, "input has no exits")
			}
		} else {
			step := steps[from]
			if !named && len(step.Exits) > 0 || named && exit != ErrorExit && !slices.Contains(step.Exits, exit) {
				failure.add(path, "pick one of the source step's declared exits")
			}
			step.Outgoing = append(step.Outgoing, edge)
		}
		steps[to].Incoming = append(steps[to].Incoming, edge)
	}
	if len(steps) > 0 && !hasStart {
		failure.add("edges", "connect input to the first step")
	}
}

// runOrder visits each layer of ready steps in source order while computing
// ancestor sets for checking references. Cyclic steps stay outside the order.
func runOrder(names []string, steps map[string]*CompiledStep) []*CompiledStep {
	order := make([]*CompiledStep, 0, len(names))
	done := make(map[string]bool, len(names))
	for {
		ready := []*CompiledStep{}
		for _, name := range names {
			step := steps[name]
			if done[name] || slices.ContainsFunc(step.Incoming, func(edge Edge) bool { return edge.From != "input" && !done[edge.From] }) {
				continue
			}
			ready = append(ready, step)
		}
		if len(ready) == 0 {
			return order
		}
		for _, step := range ready {
			step.Ancestors = map[string]bool{}
			for _, edge := range step.Incoming {
				if edge.From != "input" {
					step.Ancestors[edge.From] = true
					maps.Copy(step.Ancestors, steps[edge.From].Ancestors)
				}
			}
			step.Sequence = len(order)
			order = append(order, step)
			done[step.Name] = true
		}
	}
}
