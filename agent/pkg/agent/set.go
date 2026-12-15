package agent

import (
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// ToolSet is what the agent runs on: the tools a request offers the model, and
// the lookup a call by name goes through. The items carry their behavior, so
// Get returns something callable, not just metadata. Built by the resolver
// from the bindings a definition names — see the catalog's SelectTools.
type ToolSet interface {
	// All returns every tool, in a fixed order, so that two requests built
	// from the same set carry the same prefix.
	All() []*Tool
	// Get returns one tool by name.
	Get(name string) (*Tool, bool)
}

// NewToolSet presents a plain slice as a ToolSet.
func NewToolSet(tools []*Tool) ToolSet { return toolSetOf(tools) }

type toolSetOf []*Tool

func (s toolSetOf) All() []*Tool { return s }

func (s toolSetOf) Get(name string) (*Tool, bool) {
	for _, t := range s {
		if t.Metadata.Name == name {
			return t, true
		}
	}
	return nil, false
}

// SkillSet is the skills the agent's load_skill tool answers from.
type SkillSet interface {
	All() []*Skill
	Get(name string) (*Skill, bool)
}

// NewSkillSet presents a plain slice as a SkillSet.
func NewSkillSet(skills []*Skill) SkillSet { return skillSetOf(skills) }

type skillSetOf []*Skill

func (s skillSetOf) All() []*Skill { return s }

func (s skillSetOf) Get(name string) (*Skill, bool) {
	for _, sk := range s {
		if sk.Name == name {
			return sk, true
		}
	}
	return nil, false
}

// TaskSet is the task kinds the agent offers and starts.
type TaskSet interface {
	All() []*Task
	Get(name string) (*Task, bool)
}

// NewTaskSet presents a plain slice as a TaskSet.
func NewTaskSet(tasks []*Task) TaskSet { return taskSetOf(tasks) }

type taskSetOf []*Task

func (s taskSetOf) All() []*Task { return s }

func (s taskSetOf) Get(name string) (*Task, bool) {
	for _, t := range s {
		if t.Metadata.Name == name {
			return t, true
		}
	}
	return nil, false
}

// MetadataView adapts a TaskSet to common.TaskSet (and so to
// common.MetadataSource) for callers that only need the metadata — the
// ingress, for instance.
func MetadataView(s TaskSet) common.TaskSet { return taskMetaSet{s} }

type taskMetaSet struct{ set TaskSet }

func (s taskMetaSet) All() []common.TaskMetadata {
	out := make([]common.TaskMetadata, 0, len(s.set.All()))
	for _, t := range s.set.All() {
		out = append(out, t.Metadata)
	}
	return out
}

func (s taskMetaSet) Get(name string) (common.TaskMetadata, bool) {
	if t, ok := s.set.Get(name); ok {
		return t.Metadata, true
	}
	return common.TaskMetadata{}, false
}
