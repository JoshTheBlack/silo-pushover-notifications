package main

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/events"
	protobuf "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// mediaRequest is a MediaRequest row in the fake queue.
func mediaRequest(id, title, mediaType, status, outcome string, created time.Time, userID, profileID string) map[string]any {
	return map[string]any{
		"id": id, "provider": "tmdb", "media_type": mediaType, "tmdb_id": 693134, "title": title, "year": 2024,
		"status": status, "outcome": outcome, "state": status, "seasons": []any{}, "season_progress": []any{},
		"source": "direct", "is_anime": false, "targets": []any{}, "requested_by_user_id": userID,
		"requested_by_profile_id": profileID, "created_at": created.UTC().Format(time.RFC3339Nano),
		"updated_at": created.UTC().Format(time.RFC3339Nano),
	}
}

func (h *harness) setRequests(rows ...map[string]any) {
	h.siloMu.Lock()
	h.requests = rows
	h.siloMu.Unlock()
}

func TestServerWatchAnnouncesRequests(t *testing.T) {
	h := newHarness(t)
	h.optInAdmin(t, 7, "p1", testUserKey, onlyAlerts(alertRequestNew, alertRequestFailed, alertRequestDone))
	base := testNow

	// The first run only records the queue as it stands.
	old := mediaRequest("r1", "Old Movie", "movie", "pending", "active", base.Add(-time.Hour), "13", "")
	h.setRequests(old)
	h.mustRun(t, capServerWatch)
	if n := len(h.sentTo(testUserKey)); n != 0 {
		t.Fatalf("the first run announced %d requests", n)
	}

	// Two new ones: a series waiting for approval and a movie Silo approved.
	series := mediaRequest("r2", "Severance", "series", "pending", "active", base.Add(time.Minute), "7", "p2")
	series["seasons"] = []any{1, 2}
	movie := mediaRequest("r3", "Dune: Part Two", "movie", "approved", "active", base.Add(2*time.Minute), "13", "")
	movie["source"] = "watchlist"
	h.setRequests(old, series, movie)
	h.mustRun(t, capServerWatch)
	sent := h.sentTo(testUserKey)
	got := h.sentMessages(testUserKey)
	if len(sent) != 2 {
		t.Fatalf("sent %q", got)
	}
	want := []string{
		"New request from josh (Kid): Severance (2024) · Series\nSeasons 1–2\nNeeds your approval",
		"New request from bob: Dune: Part Two (2024) · Movie\nApproved automatically\nFrom their watchlist",
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if sent[0].Get("url") != "https://silo.example.com/admin/requests" {
		t.Fatalf("link = %q", sent[0].Get("url"))
	}

	// Nothing new: nothing sent.
	h.mustRun(t, capServerWatch)
	if n := len(h.sentTo(testUserKey)); n != 2 {
		t.Fatalf("a repeat run sent %d", n-2)
	}

	// The series arrives, the movie fails, and the old request leaves the
	// queue (its history says it was declined: nothing to say).
	series["status"] = "completed"
	series["library_content_id"] = "series-sev"
	movie["outcome"] = "failed"
	h.setRequests(series, movie)
	h.siloMu.Lock()
	h.requestEvents["r1"] = []map[string]any{{"id": "e1", "type": "outcome_declined", "created_at": base.Format(time.RFC3339Nano)}}
	h.siloMu.Unlock()
	h.mustRun(t, capServerWatch)
	sent = h.sentTo(testUserKey)[2:]
	got = nil
	for _, m := range sent {
		got = append(got, m.Get("title"))
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"Now available: Severance (2024)", "Request failed: Dune: Part Two (2024)"}) {
		t.Fatalf("closed requests sent %q", got)
	}
	for _, m := range sent {
		if strings.HasPrefix(m.Get("title"), "Now available") && m.Get("url") != "https://silo.example.com/item/series-sev" {
			t.Fatalf("available link = %q", m.Get("url"))
		}
	}
	if h.callsTo("/api/v2/admin/requests/r1/events") != 1 {
		t.Fatal("the declined request's history wasn't read")
	}

	// Switching the alerts off forgets the queue; switching them on again
	// starts from where things stand, without a flood.
	h.optInAdmin(t, 7, "p1", testUserKey, onlyAlerts(alertStreamStarted))
	h.mustRun(t, capServerWatch)
	h.optInAdmin(t, 7, "p1", testUserKey, onlyAlerts(alertRequestNew))
	h.setRequests(series, movie, mediaRequest("r9", "New One", "movie", "pending", "active", base.Add(-30*time.Minute), "13", ""))
	before := len(h.sentTo(testUserKey))
	h.mustRun(t, capServerWatch)
	if n := len(h.sentTo(testUserKey)) - before; n != 0 {
		t.Fatalf("re-enabling announced %d old requests", n)
	}
}

func TestServerWatchSkipsWithoutKeyOrAdmins(t *testing.T) {
	h := newHarness(t)
	out := h.mustRun(t, capServerWatch)
	if !strings.HasPrefix(out["status"].(string), "skipped") {
		t.Fatalf("status = %v", out)
	}
	if h.callsTo("/api/v2/admin/requests") != 0 {
		t.Fatal("read the queue with nobody to tell")
	}
}

func TestServerWatchProblemReports(t *testing.T) {
	h := newHarness(t)
	h.optInAdmin(t, 7, "p1", testUserKey, onlyAlerts(alertIssuesNew))
	counts := func(open, resolved int) {
		h.siloMu.Lock()
		h.static["/api/v2/admin/issues/counts"] = map[string]any{"enabled": true, "open": open, "resolved": resolved, "dismissed": 0}
		h.siloMu.Unlock()
	}
	counts(1, 4)
	h.mustRun(t, capServerWatch)
	// One fixed and two reported between runs: two new.
	counts(2, 5)
	h.mustRun(t, capServerWatch)
	got := h.sentMessages(testUserKey)
	if len(got) != 1 || got[0] != "2 new problems were reported: 2 open in Admin > Issues" {
		t.Fatalf("sent %q", got)
	}
	if u := h.sentTo(testUserKey)[0].Get("url"); u != "https://silo.example.com/admin/issues" {
		t.Fatalf("link = %q", u)
	}
	counts(1, 6)
	h.mustRun(t, capServerWatch)
	if n := len(h.sentTo(testUserKey)); n != 1 {
		t.Fatal("a fixed problem was announced")
	}
}

func catalogItem(id, kind, title string, added time.Time, extra map[string]any) map[string]any {
	it := map[string]any{"content_id": id, "type": kind, "title": title, "library_ids": []any{"1"}, "added_at": added.UTC().Format(time.RFC3339Nano), "versions": []any{}}
	maps.Copy(it, extra)
	return it
}

func TestServerWatchRecentlyAdded(t *testing.T) {
	h := newHarness(t)
	h.optInAdmin(t, 7, "p1", testUserKey, onlyAlerts(alertLibraryAdded))
	start := testNow
	h.clock(start)
	h.mustRun(t, capServerWatch) // seeds at start

	ep := func(n int) map[string]any {
		return catalogItem("bear-3-"+string(rune('0'+n)), "episode", "Episode", start.Add(time.Minute), map[string]any{
			"series_id": "bear", "series_title": "The Bear", "season_number": 3, "episode_number": n,
		})
	}
	h.siloMu.Lock()
	h.added = []map[string]any{
		catalogItem("old", "movie", "Before", start.Add(-time.Hour), nil),
		catalogItem("dune", "movie", "Dune: Part Two", start.Add(time.Minute), map[string]any{"year": 2024}),
		ep(1), ep(2), ep(3),
	}
	h.siloMu.Unlock()

	h.clock(start.Add(2 * time.Minute))
	out := h.mustRun(t, capServerWatch)
	if n := len(h.sentTo(testUserKey)); n != 0 || out["library_titles_waiting"] != float64(4) {
		t.Fatalf("sent %d during the scan; output %v", n, out)
	}
	// Quiet for ten minutes: one summary.
	h.clock(start.Add(13 * time.Minute))
	h.mustRun(t, capServerWatch)
	got := h.sentMessages(testUserKey)
	if len(got) != 1 || got[0] != "Added to Silo: 1 movie and 3 episodes: Dune: Part Two (2024)\nThe Bear: 3 episodes (S03E01–S03E03)" {
		t.Fatalf("sent %q", got)
	}
	h.clock(start.Add(30 * time.Minute))
	h.mustRun(t, capServerWatch)
	if n := len(h.sentTo(testUserKey)); n != 1 {
		t.Fatalf("the same titles were announced %d times", n)
	}
}

func TestSeasonsLabel(t *testing.T) {
	for _, c := range []struct {
		kind    string
		seasons []int
		want    string
	}{
		{"movie", nil, ""}, {"series", nil, "All seasons"}, {"series", []int{2}, "Season 2"},
		{"series", []int{3, 1, 2}, "Seasons 1–3"}, {"series", []int{1, 3, 5}, "Seasons 1, 3, 5"},
	} {
		if got := seasonsLabel(c.kind, c.seasons); got != c.want {
			t.Errorf("seasonsLabel(%s, %v) = %q, want %q", c.kind, c.seasons, got, c.want)
		}
	}
}

// --- Notification channel ---

func destinationConfig(t *testing.T, fields map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(fields)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestChannelValidateDestination(t *testing.T) {
	h := newHarness(t)
	ch := &channelServer{plugin: h.plugin}
	h.plugin.setConfig(adminConfig{DefaultAppToken: testAppToken})
	for _, c := range []struct {
		name   string
		fields map[string]any
		valid  bool
		want   string
	}{
		{"good", map[string]any{"user_key": testUserKey, "device": "iphone"}, true, ""},
		{"short key", map[string]any{"user_key": "abc"}, false, "30 letters"},
		{"refused key", map[string]any{"user_key": "bad" + testUserKey[3:]}, false, "didn't accept"},
		{"unknown device", map[string]any{"user_key": testUserKey, "device": "tv"}, false, "no device named"},
	} {
		resp, err := ch.ValidateDestination(context.Background(), &pluginv1.ValidateNotificationDestinationRequest{Config: destinationConfig(t, c.fields), CapabilityId: capChannel})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if resp.GetValid() != c.valid || !strings.Contains(resp.GetMessage(), c.want) {
			t.Errorf("%s: valid %v message %q", c.name, resp.GetValid(), resp.GetMessage())
		}
	}
	// No shared token and none entered.
	h.plugin.setConfig(adminConfig{})
	resp, _ := ch.ValidateDestination(context.Background(), &pluginv1.ValidateNotificationDestinationRequest{Config: destinationConfig(t, map[string]any{"user_key": testUserKey})})
	if resp.GetValid() || !strings.Contains(resp.GetMessage(), "shared Pushover application token") {
		t.Fatalf("without a token: %v %q", resp.GetValid(), resp.GetMessage())
	}
}

func TestChannelSendNotification(t *testing.T) {
	h := newHarness(t)
	ch := &channelServer{plugin: h.plugin}
	h.plugin.setConfig(adminConfig{DefaultAppToken: testAppToken})
	details, _ := structpb.NewStruct(map[string]any{"profile_id": "p9", "user_id": "9", "type": "request.approved"})
	req := &pluginv1.SendNotificationRequest{
		DestinationId: "d1", DeliveryKey: "k1", Attempt: 1,
		Config: destinationConfig(t, map[string]any{"user_key": testAdmin2Key, "sound": "default", "priority": "1"}),
		Message: &pluginv1.NotificationMessage{
			Type: "request.approved", Title: "Request approved", Body: "Dune: Part Two was approved.",
			Url: "https://silo.example.com/item/dune", CreatedAt: timestamppb.New(testNow), Details: details,
		},
	}
	send := func() *pluginv1.SendNotificationResponse {
		resp, err := ch.SendNotification(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	if resp := send(); resp.GetOutcome() != pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DELIVERED {
		t.Fatalf("outcome %v %q", resp.GetOutcome(), resp.GetMessage())
	}
	sent := h.sentTo(testAdmin2Key)
	if len(sent) != 1 || sent[0].Get("title") != "Request approved" || sent[0].Get("priority") != "1" || sent[0].Get("sound") != "" ||
		sent[0].Get("url") != "https://silo.example.com/item/dune" || sent[0].Get("token") != testAppToken {
		t.Fatalf("sent %v", sent)
	}
	// Silo sending the same message again (a server died mid-send).
	send()
	if n := len(h.sentTo(testAdmin2Key)); n != 1 {
		t.Fatalf("a repeated delivery key sent %d", n)
	}

	// Pushover down: retry. Refusing the message: failed.
	req.DeliveryKey = "k2"
	h.pushover.fail.Store(http.StatusServiceUnavailable)
	if resp := send(); resp.GetOutcome() != pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_RETRY {
		t.Fatalf("5xx outcome %v", resp.GetOutcome())
	}
	h.pushover.fail.Store(http.StatusBadRequest)
	if resp := send(); resp.GetOutcome() != pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_FAILED {
		t.Fatalf("400 outcome %v", resp.GetOutcome())
	}
	h.pushover.fail.Store(http.StatusTooManyRequests)
	if resp := send(); resp.GetOutcome() != pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_RETRY || resp.GetRetryAfterSeconds() < 60 {
		t.Fatalf("429 outcome %v after %d", resp.GetOutcome(), resp.GetRetryAfterSeconds())
	}
	h.pushover.fail.Store(0)

	// Settings that can't work disable the destination.
	bad := proto(req)
	bad.Config = destinationConfig(t, map[string]any{"user_key": "short"})
	if resp, _ := ch.SendNotification(context.Background(), bad); resp.GetOutcome() != pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DESTINATION_INVALID {
		t.Fatalf("bad settings outcome %v", resp.GetOutcome())
	}
	if !destinationRefused(&pushoverError{HTTPStatus: 400, Errors: []string{"user identifier is not a valid user, group, or subscribed user key"}}) ||
		destinationRefused(&pushoverError{HTTPStatus: 400, Errors: []string{"message cannot be blank"}}) {
		t.Fatal("destinationRefused reads Pushover's errors wrong")
	}
}

func proto(r *pluginv1.SendNotificationRequest) *pluginv1.SendNotificationRequest {
	return protobuf.Clone(r).(*pluginv1.SendNotificationRequest)
}

// A profile whose Pushover page already sends a type to the same user key
// doesn't get it twice from its Silo destination.
func TestChannelSkipsWhatThePageSends(t *testing.T) {
	h := newHarness(t)
	h.configure(t, nil) // profile p1 of account 7, testUserKey, every type on
	ch := &channelServer{plugin: h.plugin}
	details, _ := structpb.NewStruct(map[string]any{"profile_id": "p1", "user_id": "7"})
	req := &pluginv1.SendNotificationRequest{
		DeliveryKey: "k1", Config: destinationConfig(t, map[string]any{"user_key": testUserKey}),
		Message: &pluginv1.NotificationMessage{Type: "episode.available", Title: "New episode", Body: "x", Details: details},
	}
	if resp, _ := ch.SendNotification(context.Background(), req); resp.GetOutcome() != pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DELIVERED {
		t.Fatalf("outcome %v", resp.GetOutcome())
	}
	if n := len(h.sentTo(testUserKey)); n != 0 {
		t.Fatalf("sent %d duplicates", n)
	}
	// A test message always goes out.
	req.Test = true
	_, _ = ch.SendNotification(context.Background(), req)
	if n := len(h.sentTo(testUserKey)); n != 1 {
		t.Fatalf("test message sent %d", n)
	}
}

// --- Silo build 3356 payload shapes ---

// projected is a fixture as a 3356 host delivers it: cut down to the SDK's
// public payload type.
func projected(t *testing.T, name, eventID, file string) *pluginv1.HandleEventRequest {
	t.Helper()
	raw, err := json.Marshal(fixture(t, file))
	if err != nil {
		t.Fatal(err)
	}
	out, err := events.Project(name, raw)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatal(err)
	}
	s, err := structpb.NewStruct(m)
	if err != nil {
		t.Fatal(err)
	}
	return &pluginv1.HandleEventRequest{EventName: name, EventId: eventID, Payload: s}
}

// The event no longer carries the client label, resolutions, hardware or
// duration; the alert fills them from Silo's session list, whose rows now
// name episodes as history does (series_title, media_item_id).
func TestProjectedStartIsFilledFromTheSessionList(t *testing.T) {
	h := newHarness(t)
	h.optInAdmin(t, 7, "p1", testUserKey, and(onlyAlerts(alertStreamStarted),
		wording(alertStreamStarted, "{title}", "{episode_title}\n{device}\n{video} · {hw_accel}\n{subtitles}\n{transcode_reasons}")))
	row := liveRow(t, "session_started", map[string]any{
		"adaptation_reasons": []any{"dynamic_range_unsupported"},
		"subtitle":           map[string]any{"delivery": "burn_in", "format": "hdmv_pgs_subtitle", "language": "eng", "forced": false, "hearing_impaired": false, "source": "embedded", "track_id": "3"},
	})
	delete(row, "series_name")
	delete(row, "episode_name")
	delete(row, "content_id")
	row["series_title"], row["media_item_id"] = "Severance", "ep-s2e1"
	h.setLive(row)

	h.mustHandle(t, projected(t, eventSessionStarted, "e1", "session_started"))
	got := h.sentMessages(testUserKey)
	want := "Severance S02E01: Hello, Ms. Cobel\nLiving Room TV\n4K → 1080p · nvenc\nEnglish PGS subtitles (burned in)\nHDR not supported"
	if len(got) != 1 || got[0] != want {
		t.Fatalf("sent %q\nwant %q", got, want)
	}
}

// A stop's event lacks played time and the client version; the playback
// history entry has them.
func TestProjectedStopIsFilledFromPlaybackHistory(t *testing.T) {
	h := newHarness(t)
	h.optInAdmin(t, 7, "p1", testUserKey, and(onlyAlerts(alertStreamStopped), wording(alertStreamStopped, "{title}", "Watched {watched}\n{client} · {location}")))
	entry := fixture(t, "session_stopped")["history"].(map[string]any)
	entry["stream_location"] = "remote"
	h.siloMu.Lock()
	h.history["sess-ep1"] = entry
	h.siloMu.Unlock()
	h.mustHandle(t, projected(t, eventSessionStopped, "e9", "session_stopped"))
	got := h.sentMessages(testUserKey)
	if len(got) != 1 || got[0] != "Severance S02E01: Watched 42m\nSilo for Android TV 2.4.1 · Remote" {
		t.Fatalf("sent %q", got)
	}
}

func TestScanEventWithStringLibraryID(t *testing.T) {
	h := newHarness(t)
	h.optInAdmin(t, 7, "p1", testUserKey, onlyAlerts(alertScanFailed))
	payload := scanFailedPayload()
	payload["library_id"] = "1"
	h.mustHandle(t, serverEvent(t, eventScanFailed, "01JSCAN9", payload))
	if got := h.sentMessages(testUserKey); len(got) != 1 || !strings.HasPrefix(got[0], "Scan failed: Movies") {
		t.Fatalf("sent %q", got)
	}
}

// --- Health: GPUs, memory kills, CPU ---

func TestHealthCheckGPUAndMemoryKills(t *testing.T) {
	h := newHarness(t)
	h.optInAdmin(t, 7, "p1", testUserKey, and(onlyAlerts(alertHealth, alertHealthRecovered), func(a *AdminSettings) { a.Limits.CPUPct = 90 }))
	gpu := func(n int, kills int) func(map[string]any) {
		gpus := []any{}
		for range n {
			gpus = append(gpus, map[string]any{"device": "0", "sessions": 0, "source": "nvidia-smi", "vendor": "nvidia"})
		}
		return editNode("3", map[string]any{"resources": map[string]any{
			"gpu":         gpus,
			"attribution": map[string]any{"cgroup_memory": map[string]any{"version": "v2", "scope": "leaf", "oom_kills": kills}},
		}})
	}
	h.serveHealth(t)
	h.serve(t, pathNodes, "nodes_summary", gpu(1, 0))
	h.mustRun(t, capHealthCheck)
	if n := len(h.sentTo(testUserKey)); n != 0 {
		t.Fatalf("a healthy first check sent %d", n)
	}

	h.serve(t, pathNodes, "nodes_summary", gpu(0, 2))
	h.serve(t, pathResources, "system_resources", editSystem(map[string]any{"cpu_pct": 97}))
	h.mustRun(t, capHealthCheck)
	got := h.sentMessages(testUserKey)
	if len(got) != 1 || !strings.Contains(got[0], "Transcode node “gpu-1” can't see its GPU any more") ||
		!strings.Contains(got[0], "Transcode node “gpu-1” ran out of memory: 2 processes were killed") ||
		!strings.Contains(got[0], "CPU is 97% busy (limit 90%)") {
		t.Fatalf("sent %q", got)
	}

	// The card comes back and the CPU calms down: one recovery; the kills
	// aren't repeated.
	h.serve(t, pathNodes, "nodes_summary", gpu(1, 2))
	h.serve(t, pathResources, "system_resources", nil)
	h.mustRun(t, capHealthCheck)
	got = h.sentMessages(testUserKey)
	if len(got) != 2 || !strings.Contains(got[1], "sees its GPU again") || !strings.Contains(got[1], "CPU is down to 12%") || strings.Contains(got[1], "memory") {
		t.Fatalf("sent %q", got)
	}
}

// --- Digest extras ---

func TestDigestInsightsAndQueues(t *testing.T) {
	d := &digestStats{
		insights: map[string]*siloInsights{"America/New_York": {}},
		requests: &siloRequestCounts{RequestsEnabled: true, NeedsApproval: 2, Failed: 1},
		issues:   &siloIssueCounts{Enabled: true, Open: 3},
	}
	in := d.insights["America/New_York"]
	at := time.Date(2026, 11, 8, 2, 10, 0, 0, time.UTC) // Sat 21:10 in New York
	in.Summary.PeakConcurrentStreams, in.Summary.PeakConcurrentAt = 4, &at
	in.Heatmap = append(in.Heatmap, struct {
		DayOfWeek    int   `json:"day_of_week"`
		Hour         int   `json:"hour"`
		Plays        int64 `json:"plays"`
		WatchSeconds int64 `json:"watch_seconds"`
	}{DayOfWeek: 5, Hour: 20, Plays: 9, WatchSeconds: 30000})
	a := &AdminSettings{TimeZone: "America/New_York"}
	peak, busiest := d.insightLines(a)
	if peak != "Peak: 4 streams at once (Sat 21:10)" || busiest != "Busiest: Saturday 8PM–9PM" {
		t.Fatalf("peak %q busiest %q", peak, busiest)
	}
	if d.requestLine() != "Requests: 2 waiting for approval, 1 failed" || d.issueLine() != "Problem reports: 3 open" {
		t.Fatalf("lines %q %q", d.requestLine(), d.issueLine())
	}
}

// --- Problem report notices to the reporter ---

func TestIssueNoticeHasItsOwnType(t *testing.T) {
	if got := notificationTypeByKey("issue.resolved").Key; got != "issue.resolved" {
		t.Fatalf("type = %q", got)
	}
	vars := deliveryVars(delivery{Type: "issue.reply", SeriesTitle: "Severance", ReasonFlags: json.RawMessage(`{"title":"Severance"}`)}, "Kids")
	if renderTemplate(notificationTypeByKey("issue.reply").DefaultMessage, vars, false) != "Severance\nAn admin replied to your problem report. Open Silo to read it." {
		t.Fatalf("vars = %v", vars)
	}
}

// wording sets an alert's title and message templates.
func wording(kind, title, message string) func(*AdminSettings) {
	return func(a *AdminSettings) {
		s := a.alert(kind)
		s.Title, s.Message = title, message
		a.Alerts[kind] = s
	}
}
