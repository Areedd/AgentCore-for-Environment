package host

import (
	"context"

	core "github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/gateway"
)

func (a *App) RunGateways(ctx context.Context, gateways ...gateway.Gateway) error {
	a.gatewaysMu.Lock()
	if a.gatewaysClosing || a.Root.StdCtx().Err() != nil {
		a.gatewaysMu.Unlock()
		return core.ErrUnavailable
	}
	a.gatewaysWG.Add(1)
	a.gatewaysMu.Unlock()
	defer a.gatewaysWG.Done()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(a.Root.StdCtx(), cancel)
	defer stop()
	return gateway.Run(ctx, gateway.Bus{Submitter: a.Manager, Stream: a.Stream, History: a.Store, PrepareACP: a.PrepareACPSession}, gateways...)
}

func (a *App) joinGateways() {
	a.gatewaysMu.Lock()
	a.gatewaysClosing = true
	a.gatewaysMu.Unlock()
	a.gatewaysWG.Wait()
}
