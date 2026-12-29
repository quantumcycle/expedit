package redis_test

import (
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"github.com/quantumcycle/expedit/core/loadtest"
	subredis "github.com/quantumcycle/expedit/redis"
	"github.com/redis/go-redis/v9"
)

func TestExplicitConsumerGroup(t *testing.T) {
	const group = "workers"

	t.Run("should propagate a creation error other than BUSYGROUP", func(t *testing.T) {
		g := NewGomegaWithT(t)
		client := setupRedisSubscriber(t).client
		stream := newStreamName()
		g.Expect(client.Set(t.Context(), stream, "not a stream", 0).Err()).To(Succeed())

		created, err := subredis.CreateConsumerGroup(t.Context(), client, stream, group, subredis.StartFromBeginning)
		g.Expect(created).To(BeFalse())
		g.Expect(err).To(MatchError(ContainSubstring("WRONGTYPE")))
	})

	t.Run("should create a group before the first publisher and leave its position alone on retry", func(t *testing.T) {
		g := NewGomegaWithT(t)
		client := setupRedisSubscriber(t).client
		stream := newStreamName()
		ctx := t.Context()

		created, err := subredis.CreateConsumerGroup(ctx, client, stream, group, subredis.StartFromLatest)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(created).To(BeTrue())
		g.Expect(addMessage(ctx, client, stream, map[string]interface{}{"payload": "before workers"})).To(Succeed())

		// A second startup must not move the group past the message.
		created, err = subredis.CreateConsumerGroup(ctx, client, stream, group, subredis.StartFromLatest)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(created).To(BeFalse())
		groups, err := client.XInfoGroups(ctx, stream).Result()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(groups).To(HaveLen(1))
		g.Expect(groups[0].LastDeliveredID).To(Equal("0-0"))
	})

	for _, start := range []subredis.StartPosition{subredis.StartFromBeginning, subredis.StartFromLatest} {
		t.Run("should read from the provisioned position "+string(start), func(t *testing.T) {
			g := NewGomegaWithT(t)
			client := setupRedisSubscriber(t).client
			stream := newStreamName()
			ctx := t.Context()

			add := func(value string) string {
				id, err := client.XAdd(ctx, &redis.XAddArgs{
					Stream: stream, Values: map[string]interface{}{"payload": value},
				}).Result()
				g.Expect(err).NotTo(HaveOccurred())
				return id
			}
			before := add("before group")
			created, err := subredis.CreateConsumerGroup(ctx, client, stream, group, start)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(created).To(BeTrue())
			after := add("after group, before worker")

			// Workers don't need permission to create groups.
			workerClient := setupRedisSubscriber(t).client
			workerClient.AddHook(failingCommandHook{command: "xgroup"})
			sub, err := subredis.NewRedisSubscriber(workerClient, stream,
				subredis.WithExistingConsumerGroup(group), subredis.WithBlockTimeout(50*time.Millisecond))
			g.Expect(err).NotTo(HaveOccurred())
			received := loadtest.NewRecorder()
			r := startReceive(t, sub, recordTo(received, "worker"))
			want := []string{after}
			if start == subredis.StartFromBeginning {
				want = []string{before, after}
			}
			g.Eventually(func() int { return received.Count("worker") }, 5*time.Second).Should(BeNumerically(">=", len(want)))
			g.Expect(r.stop()).To(Succeed())
			g.Expect(received.IDs("worker")).To(ConsistOf(want))
			g.Expect(pendingCount(ctx, client, stream, group)).To(BeZero())

			// Retrying provisioning after delivery must not rewind the group.
			created, err = subredis.CreateConsumerGroup(ctx, client, stream, group, subredis.StartFromBeginning)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(created).To(BeFalse())
			groups, err := client.XInfoGroups(ctx, stream).Result()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(groups).To(HaveLen(1))
			g.Expect(groups[0].LastDeliveredID).To(Equal(after))
		})
	}

	for _, streamExists := range []bool{false, true} {
		name := "should not create a missing stream"
		if streamExists {
			name = "should not create a missing group on an existing stream"
		}
		t.Run(name, func(t *testing.T) {
			g := NewGomegaWithT(t)
			client := setupRedisSubscriber(t).client
			stream := newStreamName()
			ctx := t.Context()
			if streamExists {
				g.Expect(addMessage(ctx, client, stream, map[string]interface{}{"payload": "existing"})).To(Succeed())
			}
			sub, err := subredis.NewRedisSubscriber(client, stream, subredis.WithExistingConsumerGroup(group))
			g.Expect(err).NotTo(HaveOccurred())
			r := startReceive(t, sub, recordTo(loadtest.NewRecorder(), "unused"))
			g.Eventually(r.done, 5*time.Second).Should(BeClosed())
			g.Expect(r.err).To(MatchError(subredis.ConsumerGroupDoesntExistErr))
			if streamExists {
				g.Expect(client.XInfoGroups(ctx, stream).Result()).To(BeEmpty())
			} else {
				g.Expect(client.Exists(ctx, stream).Result()).To(BeZero())
			}
		})
	}

	t.Run("should reject conflicting options instead of silently ignoring them", func(t *testing.T) {
		g := NewGomegaWithT(t)
		client := setupRedisSubscriber(t).client
		for _, opt := range []subredis.SubscriberOption{
			subredis.WithConsumerGroup(group),
			subredis.WithConsumerGroupStartID(subredis.StartFromLatest),
			subredis.WithConsumerGroupCreateStreamIfMissing(true),
		} {
			_, err := subredis.NewRedisSubscriber(client, newStreamName(), opt, subredis.WithExistingConsumerGroup(group))
			g.Expect(err).To(HaveOccurred())
		}
		_, err := subredis.NewRedisSubscriber(client, newStreamName(), subredis.WithExistingConsumerGroup(""))
		g.Expect(err).To(HaveOccurred())
	})
}
