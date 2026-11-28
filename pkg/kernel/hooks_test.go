package kernel

import (
	"errors"
	"reflect"
	"testing"
)

func TestApprovedToolHooksStillRunLaterGuards(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	call := ToolCallRequest{CallID: "c", Name: "env.run", Arguments: []byte(`{}`)}
	approval := ApprovalPayload{CallID: call.CallID, ToolName: call.Name, Arguments: call.Arguments, Reason: "risk"}
	_ = root.RegisterHook(HookBeforeToolCall, func(_ *RunContext, _ any) HookResult { return HookResult{Action: HookSuspend, Approval: &approval} })
	denied := errors.New("later guard denies")
	_ = root.RegisterHook(HookBeforeToolCall, func(_ *RunContext, _ any) HookResult { return HookResult{Action: HookAbort, Err: denied} })
	if result := root.RunApprovedToolHooks(call, approval); !errors.Is(result.Err, denied) {
		t.Fatal("approval skipped a later guard", result)
	}
	changed := approval
	changed.Arguments = []byte(`{"changed":true}`)
	if result := root.RunApprovedToolHooks(call, changed); result.Action != HookSuspend {
		t.Fatal("approval authorized different arguments", result)
	}
}

func TestHookOnionOrderMutationAndLeafScope(t *testing.T) {
	for _, point := range []HookPoint{HookBeforeThink, HookBeforeToolCall, HookAfterToolCall} {
		t.Run(string(point), func(t *testing.T) {
			root := testRoot(t, BudgetLimits{})
			child := root.Fork(scopeOptions(ScopeTurn))
			leaf := child.Fork(scopeOptions(ScopeToolCall))
			var order []int
			for i, scope := range []*RunContext{root, child, leaf} {
				for j := 0; j < 2; j++ {
					id := i*2 + j
					if err := scope.RegisterHook(point, func(caller *RunContext, payload any) HookResult {
						if caller != leaf {
							t.Error("inherited hook did not receive requesting scope")
						}
						caller.GetService("test") // 若回调持有作用域锁，此处会死锁。
						order = append(order, id)
						return HookResult{Action: HookMutate, Payload: payload.(int) + 1}
					}); err != nil {
						t.Fatal(err)
					}
				}
			}
			result := leaf.RunHooks(point, 0)
			want := []int{0, 1, 2, 3, 4, 5}
			if point == HookAfterToolCall {
				want = []int{4, 5, 2, 3, 0, 1}
			}
			if !reflect.DeepEqual(order, want) || result.Payload != 6 || result.Action != HookMutate {
				t.Fatalf("order %v result %+v", order, result)
			}
		})
	}
}

func TestHookAbortSuspendAndPanicStopChain(t *testing.T) {
	approval := &ApprovalPayload{CallID: "call-1", ToolName: "dangerous"}
	for _, kind := range []string{"abort", "suspend", "panic", "error", "invalid"} {
		t.Run(kind, func(t *testing.T) {
			root := testRoot(t, BudgetLimits{})
			child := root.Fork(scopeOptions(ScopeTurn))
			_ = root.RegisterHook(HookBeforeToolCall, func(_ *RunContext, _ any) HookResult {
				return HookResult{Action: HookMutate, Payload: "checked"}
			})
			_ = child.RegisterHook(HookBeforeToolCall, func(_ *RunContext, _ any) HookResult {
				switch kind {
				case "abort":
					return HookResult{Action: HookAbort}
				case "suspend":
					return HookResult{Action: HookSuspend, Approval: approval}
				case "panic":
					panic("intentional hook test")
				case "error":
					return HookResult{Err: errors.New("guard failed")}
				default:
					return HookResult{Action: HookAction(99)}
				}
			})
			var later, cleaned bool
			_ = child.RegisterHook(HookBeforeToolCall, func(_ *RunContext, _ any) HookResult { later = true; return HookResult{} })
			child.Effect(func() { cleaned = true })
			result := child.RunHooks(HookBeforeToolCall, "raw")
			if later || result.Payload != "checked" {
				t.Fatalf("chain did not stop with latest payload: %+v", result)
			}
			if kind == "suspend" {
				if result.Action != HookSuspend || result.Approval != approval {
					t.Fatal("approval lost")
				}
			} else if result.Action != HookAbort {
				t.Fatal("expected abort")
			}
			if kind == "panic" && !errors.Is(result.Err, ErrHookPanic) {
				t.Fatal("panic not converted to error")
			}
			child.Dispose(nil)
			if !cleaned {
				t.Fatal("hook outcome prevented cleanup")
			}
		})
	}
}

func TestHooksSnapshotAndValidation(t *testing.T) {
	root := testRoot(t, BudgetLimits{})
	var late int
	_ = root.RegisterHook(HookBeforeThink, func(_ *RunContext, _ any) HookResult {
		_ = root.RegisterHook(HookBeforeThink, func(_ *RunContext, _ any) HookResult { late++; return HookResult{} })
		return HookResult{Action: HookMutate, Payload: nil}
	})
	if result := root.RunHooks(HookBeforeThink, "value"); result.Payload != nil || late != 0 {
		t.Fatal("hook mutation or current-run registration snapshot broken")
	}
	root.RunHooks(HookBeforeThink, nil)
	if late != 1 {
		t.Fatal("new hook not visible on next run")
	}
	if err := root.RegisterHook(HookBeforeThink, nil); !errors.Is(err, ErrInvalidHook) {
		t.Fatal("nil hook accepted")
	}
	if result := root.RunHooks("invalid", nil); !errors.Is(result.Err, ErrInvalidHook) {
		t.Fatal("invalid point accepted")
	}
	root.Dispose(nil)
	if err := root.RegisterHook(HookBeforeThink, func(_ *RunContext, _ any) HookResult { return HookResult{} }); !errors.Is(err, ErrDisposed) {
		t.Fatal("hook registered after disposal")
	}
}
