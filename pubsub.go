package redis

import (
	"context"
	"sync"
)

func (c *PubSub) resubscribe(ctx context.Context) error {
	c.mu.Lock()
	channels := make([]string, 0, len(c.channels))
	for ch := range c.channels {
		channels = append(channels, ch)
	}
	patterns := make([]string, 0, len(c.patterns))
	for p := range c.patterns {
		patterns = append(patterns, p)
	}
	shardChannels := make([]string, 0, len(c.shardChannels))
	for ch := range c.shardChannels {
		shardChannels = append(shardChannels, ch)
	}
	c.mu.Unlock()

	if len(channels) > 0 {
		if err := c.subscribe(ctx, "SUBSCRIBE", channels...); err != nil {
			return err
		}
	}
	if len(patterns) > 0 {
		if err := c.subscribe(ctx, "PSUBSCRIBE", patterns...); err != nil {
			return err
		}
	}
	if len(shardChannels) > 0 {
		if err := c.subscribe(ctx, "SSUBSCRIBE", shardChannels...); err != nil {
			return err
		}
	}
	return nil
}