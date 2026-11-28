package contextproc

import (
	"math"
	"unicode"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// 冷启动时按文字与标点估算；有供应商用量后用相同的单位度量相邻请求的增减。
func textUnits(s string) int64 {
	var units, run int64
	for _, r := range s {
		if r < 128 && (unicode.IsLetter(r) || unicode.IsDigit(r) || r == ' ') {
			run++
		} else {
			units += (run+3)/4 + 1
			run = 0
		}
	}
	return units + (run+3)/4
}

func messageUnits(m kernel.Message) int64 {
	n := int64(5) + textUnits(m.Content) + textUnits(m.Name) + textUnits(m.ToolCallID)
	for _, c := range m.ToolCalls {
		n += 8 + textUnits(c.ID) + textUnits(c.Name) + textUnits(c.Arguments)
	}
	return n
}

// InputUnits 计算与供应商输入用量一起保存的文字单位，包含消息、工具声明和结构开销。
func InputUnits(messages []kernel.Message, tools []kernel.ToolDefinition) int64 {
	var n int64
	for _, m := range messages {
		n += messageUnits(m)
	}
	for _, t := range tools {
		n += 8 + textUnits(t.Name) + textUnits(t.Description) + textUnits(string(t.InputSchema))
	}
	return n
}

type measuredEstimator struct {
	sample   *kernel.InferenceRecord
	outputID string
}

func (p *processor) estimator(messages []kernel.Message) TokenEstimator {
	if p.opts.Estimator != nil {
		return p.opts.Estimator
	}
	for i := len(messages) - 1; i >= 0; i-- {
		m := messages[i]
		s := m.Inference
		if m.Role == kernel.RoleAssistant && s != nil && s.Usage != nil && s.Usage.PromptTokens > 0 && s.InputUnits > 0 {
			e := measuredEstimator{sample: s}
			if m.Name == "" && s.Usage.CompletionTokens > 0 {
				e.outputID = m.ID
			}
			return e
		}
	}
	return measuredEstimator{}
}

func (e measuredEstimator) Estimate(messages []kernel.Message, tools []kernel.ToolDefinition) int64 {
	n := InputUnits(messages, tools)
	if e.sample == nil {
		return n
	}
	var output int64
	for _, m := range messages {
		if e.outputID != "" && m.ID == e.outputID {
			n -= messageUnits(m)
			output = e.sample.Usage.CompletionTokens
			break
		}
	}
	// 完全相同的旧输入取上次上报值，增删的部分按上次实测的 Token 密度估算。
	value := math.Ceil(float64(n)*float64(e.sample.Usage.PromptTokens)/float64(e.sample.InputUnits)) + float64(output)
	if value >= math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(value)
}
