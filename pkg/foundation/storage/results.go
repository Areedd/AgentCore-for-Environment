package storage

import (
	"context"
	"io"
	"time"

	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
)

// ResultMetadata 描述模型可读取的不可变输出。它与对话历史、可变记忆独立，创建结果对象不代表轮次已提交。
type ResultMetadata struct {
	Ref       kernel.ResultRef
	SessionID string
	TurnID    uint64
	AgentID   string
	MessageID string
	CallID    string
	ToolName  string
	IsError   bool
	CreatedAt time.Time
}

type ResultQuery struct {
	ID     string
	Query  string
	Cursor string
	Limit  int
}

type ResultList struct {
	Items      []ResultMetadata
	NextCursor string
}

// ResultMessageIndex 是存档的可选索引，用于按原消息 ID 恢复旧会话展示过的编号。
type ResultMessageIndex interface {
	MessageResult(scope kernel.ScopeMetadata, messageID string) (kernel.ResultRef, bool)
}

// 偏移量按模型可读内容的存储字节计数。返回有效 UTF-8 和准确的 NextOffset，使客户端可从该位置连续读取。
type ResultPage struct {
	Result     kernel.ResultRef
	Offset     int64
	Content    string
	NextOffset int64
	HasMore    bool
}

type ResultMatch struct {
	ResultID string
	Offset   int64
	Excerpt  string
}

type ResultMatches struct {
	Items      []ResultMatch
	NextCursor string
}

// 以流式方式写入有界存储，无需缓存完整结果。Finish 发布已落盘的引用，Abort 不发布引用。配额不足、取消或读取失败均不得误报 Complete=true。
type ResultWriter interface {
	io.Writer
	Finish(ctx context.Context, complete bool) (kernel.ResultRef, error)
	Abort(ctx context.Context) error
}

// ResultStore 管理 Env 0 的结果存档，外部工作区仍由来源环境管理。并发写入各自创建独立的不可变对象。
// 根据可信作用域和授权判断访问权限，不能由调用方自选会话 ID。模型无覆盖或删除接口。保留策略须确保活跃历史、检查点及留存日志中的引用仍然有效。
type ResultStore interface {
	Begin(ctx context.Context, metadata ResultMetadata) (ResultWriter, error)
	List(ctx context.Context, scope kernel.ScopeMetadata, query ResultQuery) (ResultList, error)
	Read(ctx context.Context, scope kernel.ScopeMetadata, id string, offset, maxBytes int64) (ResultPage, error)
	Search(ctx context.Context, scope kernel.ScopeMetadata, query ResultQuery) (ResultMatches, error)
}
