package model

import (
	"slices"

	"github.com/charmbracelet/crush/internal/message"
)

// promptQueue is what the queue pill shows: the last fetched server queue
// plus prompts submitted behind a busy turn that no fetch has reported yet.
// Equal-text prompts match one to one, so a pending prompt that repeats one
// already queued may briefly under-count until the next fetch.
type promptQueue struct {
	fetched []string
	pending []pendingPrompt
	nextID  uint64
}

// pendingPrompt is a submitted prompt the server queue may not hold yet.
type pendingPrompt struct {
	id          uint64
	prompt      string
	attachments []message.Attachment
	settled     bool
}

// QueuedPayload is a queued prompt with its full attachments, so
// cancelling the queue can restore it losslessly (#39).
type QueuedPayload struct {
	Prompt      string
	Attachments []message.Attachment
}

// Items returns the fetched queue followed by the unreported pending prompts.
func (q *promptQueue) Items() []string {
	if len(q.pending) == 0 {
		return q.fetched
	}
	items := slices.Clone(q.fetched)
	for _, entry := range q.pending {
		items = append(items, entry.prompt)
	}
	return items
}

// Shown returns the number of prompts the pill shows.
func (q *promptQueue) Shown() int {
	return len(q.fetched) + len(q.pending)
}

// SetFetched stores a fetched queue. Settled pending prompts are dropped,
// as is any pending prompt the fetch reports, since the server now owns it.
func (q *promptQueue) SetFetched(fetched []string) {
	q.fetched = fetched
	unmatched := make(map[string]int, len(fetched))
	for _, prompt := range fetched {
		unmatched[prompt]++
	}
	q.pending = slices.DeleteFunc(q.pending, func(entry pendingPrompt) bool {
		if unmatched[entry.prompt] > 0 {
			unmatched[entry.prompt]--
			return true
		}
		return entry.settled
	})
}

// ClearServer empties the server side after the queue was cleared, along
// with settled submissions.
func (q *promptQueue) ClearServer() {
	q.SetFetched(nil)
}

// Add records a prompt being submitted behind a busy turn and returns its id.
func (q *promptQueue) Add(prompt string, attachments ...message.Attachment) uint64 {
	q.nextID++
	q.pending = append(q.pending, pendingPrompt{id: q.nextID, prompt: prompt, attachments: slices.Clone(attachments)})
	return q.nextID
}

// Payloads returns queued prompts with attachments. Fetched (server)
// entries have no local attachment record and return text-only payloads;
// locally pending entries carry their original attachments (#39).
func (q *promptQueue) Payloads() []QueuedPayload {
	items := q.Items()
	byPrompt := make(map[string][][]message.Attachment)
	for _, entry := range q.pending {
		byPrompt[entry.prompt] = append(byPrompt[entry.prompt], entry.attachments)
	}
	payloads := make([]QueuedPayload, 0, len(items))
	for _, text := range items {
		payload := QueuedPayload{Prompt: text}
		if atts, ok := byPrompt[text]; ok && len(atts) > 0 {
			payload.Attachments = atts[0]
			byPrompt[text] = atts[1:]
		}
		payloads = append(payloads, payload)
	}
	return payloads
}

// Settle marks a submission as finished. It keeps showing until the next
// fetch, which reports it if the server queued it.
func (q *promptQueue) Settle(id uint64) {
	for idx := range q.pending {
		if q.pending[idx].id == id {
			q.pending[idx].settled = true
		}
	}
}

// Reset empties the queue, pending submissions included.
func (q *promptQueue) Reset() {
	q.fetched = nil
	q.pending = nil
}
