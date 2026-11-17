package anway

import "context"

// An app declares its cron entries in its own code. SCHEDULE saves them on
// the server for a tag, the name of the app. The server runs them with the
// cron entries of its own config, and keeps them after a restart.

// CronEntry is one cron entry of Schedule: a cron schedule in UTC, such as
// "0 0 * * *", and the job that the server pushes at each run.
type CronEntry struct {
	Schedule string  `json:"schedule"`
	Job      CronJob `json:"job"`
}

// CronJob is the job of a cron entry. It has the keys and defaults of a cron
// entry in the config of the server. Event goes out as the job type. A blank
// Queue is "default". ReserveFor is in seconds, as in a Subscription.
type CronJob struct {
	Event      string         `json:"type"`
	Queue      string         `json:"queue,omitempty"`
	Args       []any          `json:"args,omitempty"`
	Retry      *int           `json:"retry,omitempty"`
	ReserveFor int            `json:"reserve_for,omitempty"`
	Custom     map[string]any `json:"custom,omitempty"`
}

type scheduleRequest struct {
	Tag     string      `json:"tag"`
	Entries []CronEntry `json:"entries"`
}

// Schedule replaces all cron entries of the tag on the server, so an entry
// that is not in entries goes away. No entries removes the tag. A bad
// schedule or an entry with no event is an error, and then nothing changes.
// The tag is required, and follows the queue name rule.
func (c *Client) Schedule(ctx context.Context, tag string, entries []CronEntry) error {
	if entries == nil {
		entries = []CronEntry{}
	}

	_, err := c.call(ctx, "SCHEDULE", scheduleRequest{Tag: tag, Entries: entries}, 0)

	return err
}

// Unschedule removes all cron entries of the tag. A missing tag is not an
// error.
func (c *Client) Unschedule(ctx context.Context, tag string) error {
	_, err := c.call(ctx, "UNSCHEDULE", map[string]string{"tag": tag}, 0)

	return err
}
