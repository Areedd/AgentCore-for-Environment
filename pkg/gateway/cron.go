package gateway

import (
	"context"
	"errors"
	"fmt"
	"time"

	core "github.com/Areedd/AgentCore-for-Environment/pkg/foundation/gateway"
	"github.com/Areedd/AgentCore-for-Environment/pkg/kernel"
	"github.com/robfig/cron/v3"
	"golang.org/x/sync/errgroup"
)

type CronJob struct {
	Schedule  string `yaml:"schedule"`
	SessionID string `yaml:"session_id"`
	Message   string `yaml:"message"`
	Preset    string `yaml:"preset"`
}
type scheduledJob struct {
	schedule cron.Schedule
	event    Event
}
type Cron struct{ jobs []scheduledJob }

func NewCron(jobs []CronJob) (Cron, error) {
	if len(jobs) == 0 || len(jobs) > 128 {
		return Cron{}, errors.New("cron requires 1–128 jobs")
	}
	var out Cron
	for _, j := range jobs {
		schedule, err := cron.ParseStandard(j.Schedule)
		if err != nil {
			return Cron{}, err
		}
		if schedule.Next(time.Now()).IsZero() {
			return Cron{}, fmt.Errorf("cron schedule has no next time: %s", j.Schedule)
		}
		event := Event{Kind: core.EventUserMessage, SessionID: j.SessionID, Preset: j.Preset, Message: &kernel.Message{Content: j.Message}}
		if err := core.ValidateEvent(event); err != nil {
			return Cron{}, err
		}
		out.jobs = append(out.jobs, scheduledJob{schedule, event})
	}
	return out, nil
}

func (Cron) Name() string { return "cron" }
func (g Cron) Start(ctx context.Context, bus SessionIngress) error {
	group, run := errgroup.WithContext(ctx)
	for _, job := range g.jobs {
		group.Go(func() error {
			for {
				next := job.schedule.Next(time.Now())
				if next.IsZero() {
					return errors.New("cron schedule has no next occurrence")
				}
				timer := time.NewTimer(time.Until(next))
				select {
				case <-run.Done():
					timer.Stop()
					return nil
				case <-timer.C:
				}
				if err := bus.Submit(run, job.event); err != nil {
					if run.Err() != nil {
						return nil
					}
					if !errors.Is(err, core.ErrQueueFull) {
						return err
					}
				}
			}
		})
	}
	return group.Wait()
}
