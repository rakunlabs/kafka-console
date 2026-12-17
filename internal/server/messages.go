package server

import (
	"fmt"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/rakunlabs/ada"

	"github.com/rakunlabs/kafka-console/internal/kafka"
)

// messages
//
//	@Summary		Read messages
//	@Description	Reads up to limit matching records and returns them with where to continue.
//	@Description	With stream=true the answer is newline-delimited JSON events (message, progress, done or error) sent as they are found; closing the connection stops the read.
//	@Tags			messages
//	@Produce		json,application/x-ndjson
//	@Param			cluster		path		string	true	"Cluster name"
//	@Param			topic		path		string	true	"Topic name"
//	@Param			start		query		string	false	"Where to start; last reads the last offset records of each partition"	Enums(newest, oldest, offset, timestamp, last)	default(newest)
//	@Param			offset		query		int		false	"Start offset, or the record count for start=last"						minimum(0)
//	@Param			timestamp	query		int		false	"Start time for start=timestamp, unix milliseconds"
//	@Param			since		query		int		false	"Skip records written before this time, unix milliseconds"
//	@Param			until		query		int		false	"Skip records written after this time, unix milliseconds"
//	@Param			exact		query		bool	false	"Check every later offset for out-of-order timestamps instead of using the time index for until"
//	@Param			limit		query		int		false	"Most records to return, at most 1000 (default 50)"								minimum(0)
//	@Param			timeout		query		int		false	"Seconds before the read stops"													minimum(0)
//	@Param			after		query		string	false	"Continue a previous read: its next as partition:offset pairs, comma separated"	example(0:120,1:98)
//	@Param			stream		query		bool	false	"Stream newline-delimited JSON events"
//	@Param			filter		query		string	false	"Filter script run on each record"
//	@Param			q			query		string	false	"Keep records whose key, value or headers contain this text (case-insensitive)"
//	@Param			raw			query		bool	false	"Skip Schema Registry decoding"
//	@Param			key_as		query		string	false	"Read keys in this format instead of guessing"		Enums(text, json, msgpack, cbor, hex, base64, uint)
//	@Param			value_as	query		string	false	"Read values in this format instead of guessing"	Enums(text, json, msgpack, cbor, hex, base64, uint)
//	@Param			partitions	query		string	false	"Comma separated partitions; empty reads all"		example(0,1,2)
//	@Success		200			{object}	kafka.ConsumeResult
//	@Failure		400			{object}	apiError	"Invalid request"
//	@Failure		403			{object}	apiError	"No access"
//	@Failure		404			{object}	apiError	"Unknown cluster or topic"
//	@Failure		502			{object}	apiError	"Kafka error"
//	@Failure		504			{object}	apiError	"The read timed out"
//	@Router			/clusters/{cluster}/topics/{topic}/messages [get]
func (s *Server) messages(c *ada.Context) error {
	q := c.Request.URL.Query()

	p, err := parseRead(q, []string{kafka.StartNewest, kafka.StartOldest, kafka.StartOffset, kafka.StartTimestamp, kafka.StartLast},
		"offset", "timestamp", "since", "until", "limit", "timeout")
	if err != nil {
		return err
	}

	req := kafka.ConsumeRequest{
		Start:      p.start,
		Offset:     p.ints["offset"],
		Timestamp:  p.ints["timestamp"],
		Since:      p.optional("since"),
		Until:      p.optional("until"),
		Limit:      int(p.ints["limit"]),
		Filter:     p.filter,
		Search:     p.search,
		Timeout:    time.Duration(p.ints["timeout"]) * time.Second,
		Raw:        p.raw,
		Exact:      q.Get("exact") == "true",
		As:         p.as,
		Partitions: p.partitions,
	}

	if req.After, err = resumeAt(q); err != nil {
		return err
	}

	if q.Get("stream") == "true" {
		cl, err := s.client(c)
		if err != nil {
			return err
		}

		return s.messageStream(c, cl, req)
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Consume(c.Request.Context(), c.Request.PathValue("topic"), req)
	})
}

// messageStreamEvent is one line of a streamed read: "message", "progress"
// (scanned so far and where a stopped read would continue) or a final "done"
// carrying the result without its messages.
type messageStreamEvent struct {
	Type    string               `json:"type"`
	Message *kafka.Message       `json:"message,omitempty"`
	Scanned int                  `json:"scanned"`
	Next    map[int32]int64      `json:"next,omitempty"`
	Result  *kafka.ConsumeResult `json:"result,omitempty"`
	Error   string               `json:"error,omitempty"`
}

// messageStream sends each match as a newline-delimited JSON event as soon
// as it is found. Closing the connection stops the read on the server.
func (s *Server) messageStream(c *ada.Context, cl *kafka.Client, req kafka.ConsumeRequest) error {
	out := newStream(c.Response, ndjson)

	res, err := cl.ConsumeStream(c.Request.Context(), c.Request.PathValue("topic"), req, func(e kafka.ConsumeEvent) bool {
		if e.Message != nil {
			return out.line(messageStreamEvent{Type: "message", Message: e.Message, Scanned: e.Scanned})
		}

		return out.line(messageStreamEvent{Type: "progress", Scanned: e.Scanned, Next: e.Next})
	})
	if err != nil {
		return out.finish(err, func() { out.line(messageStreamEvent{Type: "error", Error: err.Error()}) })
	}

	out.line(messageStreamEvent{Type: "done", Scanned: res.Scanned, Result: res})

	return nil
}

func recordRef(c *ada.Context) (kafka.RecordRef, error) {
	partition, err := strconv.ParseInt(c.Request.PathValue("partition"), 10, 32)
	if err != nil || partition < 0 {
		return kafka.RecordRef{}, ada.NewHTTPError(http.StatusBadRequest, "partition must be a non-negative integer")
	}
	offset, err := strconv.ParseInt(c.Request.PathValue("offset"), 10, 64)
	if err != nil || offset < 0 {
		return kafka.RecordRef{}, ada.NewHTTPError(http.StatusBadRequest, "offset must be a non-negative integer")
	}

	return kafka.RecordRef{Partition: int32(partition), Offset: offset}, nil
}

// recordTimes answers when records were written: ?at=0:12,3:40 lists
// partition:offset pairs.
//
//	@Summary		Record timestamps
//	@Description	When the given records were written.
//	@Tags			messages
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			topic	path		string	true	"Topic name"
//	@Param			at		query		string	false	"partition:offset pairs, comma separated"	example(0:12,3:40)
//	@Success		200		{array}		kafka.RecordTime
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/record-times [get]
func (s *Server) recordTimes(c *ada.Context) error {
	refs, err := parseRefs(c.Request.URL.Query().Get("at"))
	if err != nil {
		return ada.WrapHTTPError(http.StatusBadRequest, err)
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.RecordTimes(c.Request.Context(), c.Request.PathValue("topic"), refs)
	})
}

func parseRefs(text string) ([]kafka.RecordRef, error) {
	refs := []kafka.RecordRef{}
	if strings.TrimSpace(text) == "" {
		return refs, nil
	}

	for _, pair := range strings.Split(text, ",") {
		p, o, ok := strings.Cut(strings.TrimSpace(pair), ":")
		partition, perr := strconv.ParseInt(p, 10, 32)
		offset, oerr := strconv.ParseInt(o, 10, 64)
		if !ok || perr != nil || oerr != nil || partition < 0 || offset < 0 {
			return nil, fmt.Errorf("at: %q is not partition:offset", pair)
		}

		refs = append(refs, kafka.RecordRef{Partition: int32(partition), Offset: offset})
	}

	return refs, nil
}

// message
//
//	@Summary		Get one message
//	@Description	One record, decoded and without truncation.
//	@Tags			messages
//	@Produce		json
//	@Param			cluster		path		string	true	"Cluster name"
//	@Param			topic		path		string	true	"Topic name"
//	@Param			partition	path		int		true	"Partition"	minimum(0)
//	@Param			offset		path		int		true	"Offset"	minimum(0)
//	@Success		200			{object}	kafka.Message
//	@Failure		400			{object}	apiError	"Invalid request"
//	@Failure		403			{object}	apiError	"No access"
//	@Failure		404			{object}	apiError	"Unknown cluster, topic or record"
//	@Failure		502			{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/messages/{partition}/{offset} [get]
func (s *Server) message(c *ada.Context) error {
	ref, err := recordRef(c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Message(c.Request.Context(), c.Request.PathValue("topic"), ref)
	})
}

// rawMessage downloads a record's key or value (?part=key) exactly as stored,
// schema framing included.
//
//	@Summary		Download a message key or value
//	@Description	The record's key or value bytes exactly as stored, schema framing included, as an attachment.
//	@Tags			messages
//	@Produce		application/octet-stream
//	@Param			cluster		path		string	true	"Cluster name"
//	@Param			topic		path		string	true	"Topic name"
//	@Param			partition	path		int		true	"Partition"					minimum(0)
//	@Param			offset		path		int		true	"Offset"					minimum(0)
//	@Param			part		query		string	false	"Which part to download"	Enums(key, value)	default(value)
//	@Success		200			{file}		binary
//	@Failure		400			{object}	apiError	"Invalid request"
//	@Failure		403			{object}	apiError	"No access"
//	@Failure		404			{object}	apiError	"Unknown cluster, topic or record, or the part is null"
//	@Failure		502			{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/messages/{partition}/{offset}/raw [get]
func (s *Server) rawMessage(c *ada.Context) error {
	ref, err := recordRef(c)
	if err != nil {
		return err
	}

	part := c.Request.URL.Query().Get("part")
	if part != "" && part != "key" && part != "value" {
		return ada.NewHTTPError(http.StatusBadRequest, "part must be key or value")
	}

	cl, err := s.client(c)
	if err != nil {
		return err
	}

	topic := c.Request.PathValue("topic")

	rec, err := cl.RawRecord(c.Request.Context(), topic, ref)
	if err != nil {
		return fail(err)
	}

	b := rec.Value
	if part == "key" {
		b = rec.Key
	} else {
		part = "value"
	}

	if b == nil {
		return ada.NewHTTPError(http.StatusNotFound, "the record's "+part+" is null")
	}

	name := fmt.Sprintf("%s-%d-%d-%s.bin", topic, ref.Partition, ref.Offset, part)
	w := c.Response
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": name}))
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)

	return nil
}

// tail streams messages as server-sent events until the client disconnects.
//
//	@Summary		Follow a topic live
//	@Description	Server-sent events: message events (kafka.TailEvent, also carrying progress), then end with the count sent, or error. Runs until the client disconnects or limit messages were sent.
//	@Tags			messages
//	@Produce		text/event-stream
//	@Param			cluster		path		string	true	"Cluster name"
//	@Param			topic		path		string	true	"Topic name"
//	@Param			start		query		string	false	"Where to start"									Enums(newest, oldest, offset, timestamp, last)	default(newest)
//	@Param			offset		query		int		false	"Start offset, or the record count for start=last"	minimum(0)
//	@Param			timestamp	query		int		false	"Start time for start=timestamp, unix milliseconds"
//	@Param			limit		query		int		false	"Stop after this many messages; 0 means no limit"	minimum(0)
//	@Param			filter		query		string	false	"Filter script run on each record"
//	@Param			q			query		string	false	"Keep records whose key, value or headers contain this text (case-insensitive)"
//	@Param			raw			query		bool	false	"Skip Schema Registry decoding"
//	@Param			key_as		query		string	false	"Read keys in this format instead of guessing"		Enums(text, json, msgpack, cbor, hex, base64, uint)
//	@Param			value_as	query		string	false	"Read values in this format instead of guessing"	Enums(text, json, msgpack, cbor, hex, base64, uint)
//	@Param			partitions	query		string	false	"Comma separated partitions; empty reads all"		example(0,1,2)
//	@Success		200			{object}	kafka.TailEvent
//	@Failure		400			{object}	apiError	"Invalid request"
//	@Failure		403			{object}	apiError	"No access"
//	@Failure		404			{object}	apiError	"Unknown cluster or topic"
//	@Failure		429			{object}	apiError	"Too many live tails and replays running on this cluster"
//	@Failure		502			{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/tail [get]
func (s *Server) tail(c *ada.Context) error {
	p, err := parseRead(c.Request.URL.Query(), []string{kafka.StartNewest, kafka.StartOldest, kafka.StartOffset, kafka.StartTimestamp, kafka.StartLast},
		"offset", "timestamp", "limit")
	if err != nil {
		return err
	}

	cl, err := s.client(c)
	if err != nil {
		return err
	}

	req := kafka.TailRequest{
		Start:      p.start,
		Offset:     p.ints["offset"],
		Timestamp:  p.ints["timestamp"],
		Filter:     p.filter,
		Search:     p.search,
		Raw:        p.raw,
		As:         p.as,
		Partitions: p.partitions,
	}

	limit := p.ints["limit"]
	out := newStream(c.Response, eventStream)
	sent := int64(0)

	err = cl.Tail(c.Request.Context(), c.Request.PathValue("topic"), req, func(e kafka.TailEvent) bool {
		if e.Message != nil {
			sent++
		}

		if !out.event("message", e) {
			return false
		}

		return limit <= 0 || sent < limit
	})
	if err != nil {
		return out.finish(err, func() { out.event("error", map[string]string{"error": err.Error()}) })
	}

	out.event("end", map[string]int64{"sent": sent})

	return nil
}

// ─── Writes ───────────────────────────────────────────────

// produce
//
//	@Summary		Produce a message
//	@Description	Writes one record, optionally serialized through the Schema Registry.
//	@Tags			messages
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string					true	"Cluster name"
//	@Param			topic	path		string					true	"Topic name"
//	@Param			body	body		kafka.ProduceRequest	true	"Record"
//	@Success		200		{object}	kafka.ProduceResult
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/messages [post]
func (s *Server) produce(c *ada.Context) error {
	req, err := bind[kafka.ProduceRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Produce(c.Request.Context(), c.Request.PathValue("topic"), req)
	})
}

// resend
//
//	@Summary		Resend messages
//	@Description	Copies the given records, byte for byte, to the same or another topic.
//	@Tags			messages
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string				true	"Cluster name"
//	@Param			topic	path		string				true	"Topic name"
//	@Param			body	body		kafka.ResendRequest	true	"Records and target"
//	@Success		200		{array}		kafka.ResendResult
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/resend [post]
func (s *Server) resend(c *ada.Context) error {
	req, err := bind[kafka.ResendRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Resend(c.Request.Context(), c.Request.PathValue("topic"), req)
	})
}

// replay streams newline-delimited JSON events: a plan, progress and a final
// done. Closing the connection stops the replay; records still buffered in
// the producer may or may not be written, as with any cancelled produce.
//
//	@Summary		Replay a range of messages
//	@Description	Copies the records of an offset or time range, optionally filtered, to the same or another topic.
//	@Description	The answer is newline-delimited JSON events: a plan, progress and a final done. Closing the connection stops the replay.
//	@Tags			messages
//	@Accept			json
//	@Produce		application/x-ndjson
//	@Param			cluster	path		string				true	"Cluster name"
//	@Param			topic	path		string				true	"Topic name"
//	@Param			body	body		kafka.ReplayRequest	true	"Range and target"
//	@Success		200		{object}	kafka.ReplayEvent
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		429		{object}	apiError	"Too many live tails and replays running on this cluster"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/replay [post]
func (s *Server) replay(c *ada.Context) error {
	req, err := bind[kafka.ReplayRequest](c)
	if err != nil {
		return err
	}

	cl, err := s.client(c)
	if err != nil {
		return err
	}

	out := newStream(c.Response, ndjson)

	err = cl.Replay(c.Request.Context(), c.Request.PathValue("topic"), req, func(e kafka.ReplayEvent) bool {
		return out.line(e)
	})
	if err != nil {
		return out.finish(err, func() {
			out.line(kafka.ReplayEvent{Type: "done", StoppedBy: kafka.StopError, FirstError: err.Error()})
		})
	}

	return nil
}

// importRecords
//
//	@Summary		Import messages
//	@Description	Writes a batch of records, for example an export of another topic.
//	@Tags			messages
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string				true	"Cluster name"
//	@Param			topic	path		string				true	"Topic name"
//	@Param			body	body		kafka.ImportRequest	true	"Records"
//	@Success		200		{array}		kafka.ImportResult
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/import [post]
func (s *Server) importRecords(c *ada.Context) error {
	req, err := bind[kafka.ImportRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Import(c.Request.Context(), c.Request.PathValue("topic"), req)
	})
}
