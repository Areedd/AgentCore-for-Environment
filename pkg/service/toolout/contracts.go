// toolout 包负责有界输出处理，并将超限结果转存为不可变对象。
package toolout

import (
	"io"

	"github.com/Areedd/AgentCore-for-Environment/pkg/foundation/storage"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

const DefaultInlineMaxBytes int64 = 256 * 1024

type ToolObservation = kernel.ToolObservation

type Options struct {
	InlineMaxBytes  int64
	ArchiveMaxBytes int64
	PreviewMaxBytes int64
	Results         storage.ResultStore
	// 附加模式只编译一次。用于流式匹配的模式须有有限的最大宽度（不超过 4096 字节），且不能含位置断言。拒绝无界模式，以免缓存任意大小的结果。
	RedactPatterns []string
}

type ReadRequest struct {
	Call      kernel.ToolCallRequest
	MessageID string
	// Env 0 的结果页复用源对象的引用，不能递归存档。
	ExistingResult *kernel.ResultRef
}

// Processor 接管并关闭 raw。最多缓冲正文阈值加一个源字节，然后将前缀和剩余流写入有界 ResultStore。脱敏须能处理跨块匹配。
// Finish 成功落盘后返回引用及有界预览和读取提示。转存可保留完整内容，配额或传输失败则须标记不完整。存储出错不代表外部执行失败。
// 不可信的边界标签须保持转义，存储和读取的内容均经过净化。
type Processor interface {
	Read(ctx *kernel.RunContext, req ReadRequest, raw io.ReadCloser) ToolObservation
	NormalizeError(callID string, err error) ToolObservation
}
