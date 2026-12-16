package agent

import (
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// ToolSet is what the agent runs on: the tools a request offers the model, and
// the lookup a call by name goes through.
type ToolSet = common.Set[*Tool]

// NewToolSet presents a plain slice as a ToolSet.
func NewToolSet(tools []*Tool) ToolSet { return common.NewSet(tools) }

// SkillSet is the skills the agent's load_skill tool answers from.
type SkillSet = common.Set[*Skill]

// NewSkillSet presents a plain slice as a SkillSet.
func NewSkillSet(skills []*Skill) SkillSet { return common.NewSet(skills) }
