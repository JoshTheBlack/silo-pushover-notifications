package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The server watch: a scheduled task, run every minute by default, that tells
// admins about what Silo doesn't send plugins as events:
//
//   - new media requests, requests that failed, and requests that reached the
//     library, from Silo's admin request queue (GET /api/v2/admin/requests,
//     which admin:monitor:read reads since silo-server #4558). Silo posts its
//     request.* lifecycle only to server channels (Discord and webhooks), and
//     a request's submission never reaches a plugin any other way;
//   - new problem reports, from the counts of Silo's issue queue (the only
//     part of it the read-only key may read: reports hold people's words);
//   - titles added to the library, from the admin catalog listing
//     (added_after), sent as one summary once a scan has gone quiet.
//
// Each part keeps a watermark in the "watch/server" state key. The first run
// after an admin switches a part on only records where things stand, so the
// existing queue isn't announced. A part's state moves on only once its
// alerts are sent (or rejected for good); otherwise the next run works out
// the same alerts under the same IDs, and the handled log keeps anyone from
// getting one twice.

const (
	capServerWatch = "server_watch"
	watchStateKey  = "watch/server"

	// libraryQuiet is how long the library must go without new titles
	// before the plugin sends what was added, so a scan is one push.
	libraryQuiet = 10 * time.Minute
	// maxLibraryPending bounds the titles held for one summary; past it
	// they're only counted.
	maxLibraryPending = 400
	// maxOpenRequests bounds the open requests the watch follows.
	maxOpenRequests = 300
	// maxClosedLookups bounds the request histories one run reads to learn
	// how a request left the queue; the rest wait for the next run.
	maxClosedLookups = 8
	// maxLibraryLines is how many lines a recently-added summary lists.
	maxLibraryLines = 10
	// tmdbPosterBase serves a request's poster_path, a raw TMDB image path.
	tmdbPosterBase = "https://image.tmdb.org/t/p/w342"
)

// The alerts the watch sends, grouped on the page as "Requests and library".
var requestAlerts = []string{alertRequestNew, alertRequestFailed, alertRequestDone}

// watchState is the "watch/server" key. A nil part is switched off, or not
// yet seeded.
type watchState struct {
	Requests *requestWatch `json:"requests,omitempty"`
	Issues   *issueWatch   `json:"issues,omitempty"`
	Library  *libraryWatch `json:"library,omitempty"`
}

func (st *watchState) entries() int {
	n := 0
	if st.Requests != nil {
		n += len(st.Requests.Open)
	}
	if st.Library != nil {
		n += len(st.Library.Pending)
	}
	return n
}

// dropOldest sheds held titles first (they're still counted), then the
// requests followed longest.
func (st *watchState) dropOldest(n int) {
	if l := st.Library; l != nil {
		k := min(n, len(l.Pending))
		l.Pending, l.Extra, n = l.Pending[k:], l.Extra+k, n-k
	}
	if r := st.Requests; r != nil {
		for _, id := range oldestFirst(r.Open, func(o openRequest) time.Time { return o.Created }) {
			if n == 0 {
				return
			}
			delete(r.Open, id)
			n--
		}
	}
}

// requestWatch is where the request queue stood.
type requestWatch struct {
	// Since is the newest created_at seen; AtSince the IDs created at it.
	Since   time.Time              `json:"since"`
	AtSince []string               `json:"at_since,omitempty"`
	Open    map[string]openRequest `json:"open"`
}

// openRequest is a request waiting for approval or on its way, with what an
// alert about it needs once it leaves the queue.
type openRequest struct {
	Status    string    `json:"status"`
	Title     string    `json:"title"`
	Year      int       `json:"year,omitempty"`
	MediaType string    `json:"media_type,omitempty"`
	Seasons   []int     `json:"seasons,omitempty"`
	UserID    string    `json:"user_id,omitempty"`
	ProfileID string    `json:"profile_id,omitempty"`
	Poster    string    `json:"poster,omitempty"`
	TMDB      string    `json:"tmdb_poster,omitempty"`
	Content   string    `json:"content_id,omitempty"`
	Created   time.Time `json:"created"`
}

// issueWatch is the problem report counts last seen.
type issueWatch struct {
	Open  int64 `json:"open"`
	Total int64 `json:"total"`
}

// libraryWatch is the catalog watermark and the titles waiting to be sent.
type libraryWatch struct {
	Since   time.Time      `json:"since"`
	AtSince []string       `json:"at_since,omitempty"`
	Pending []addedTitle   `json:"pending,omitempty"`
	Extra   int            `json:"extra,omitempty"` // held past maxLibraryPending
	LastNew time.Time      `json:"last_new,omitzero"`
	Libs    map[string]int `json:"libs,omitempty"` // titles per library
}

// addedTitle is one catalog item waiting for the recently-added summary.
type addedTitle struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Title    string `json:"title"`
	Year     int    `json:"year,omitempty"`
	SeriesID string `json:"series_id,omitempty"`
	Series   string `json:"series,omitempty"`
	Season   *int   `json:"season,omitempty"`
	Episode  *int   `json:"episode,omitempty"`
	Poster   string `json:"poster,omitempty"`
}

// watchAlert is one alert the watch found, before it's addressed to admins.
type watchAlert struct {
	kind, key string
	vars      map[string]string
	at        time.Time
	link      string // path on Silo's web app for "Open in Silo"
	// poster finds the image, when an admin attaches posters.
	poster func(ctx context.Context) ([]byte, string)
	part   string // "requests", "issues" or "library"
}

// watchStore owns the "watch/server" key.
type watchServerStore struct {
	state stateBackend
	mu    sync.Mutex
}

func newWatchServerStore(state stateBackend) *watchServerStore {
	return &watchServerStore{state: state}
}

func (s *watchServerStore) read(ctx context.Context) (*watchState, error) {
	raw, found, err := s.state.Read(ctx, watchStateKey)
	if err != nil {
		return nil, err
	}
	st := &watchState{}
	if found && json.Unmarshal(raw, st) != nil {
		st = &watchState{} // damaged: seed again rather than announce the queue
	}
	return st, nil
}

func (s *watchServerStore) write(ctx context.Context, st *watchState) error {
	raw, err := encodeCapped(st)
	if err != nil {
		return err
	}
	return s.state.Write(ctx, watchStateKey, raw)
}

// runServerWatch is the server watch task.
func (p *Plugin) runServerWatch(ctx context.Context, now time.Time) (map[string]any, error) {
	log := p.logger.With("task", capServerWatch)
	cfg := p.config()
	if cfg.MonitorAPIKey == "" {
		return map[string]any{"status": "skipped: no read-only Silo key"}, nil
	}
	admins, err := waitForHost(ctx, func() ([]*AdminSettings, error) { return p.admins.List(ctx) })
	if err != nil {
		log.Warn("could not load admin alert settings", "error", err)
		return nil, fmt.Errorf("load admin alert settings: %w", err)
	}
	wants := func(kinds ...string) bool {
		return slices.ContainsFunc(admins, func(a *AdminSettings) bool {
			return slices.ContainsFunc(kinds, func(k string) bool { return a.alert(k).Enabled })
		})
	}
	wantRequests, wantIssues, wantLibrary := wants(requestAlerts...), wants(alertIssuesNew), wants(alertLibraryAdded)

	p.watchServer.mu.Lock()
	defer p.watchServer.mu.Unlock()
	st, err := waitForHost(ctx, func() (*watchState, error) { return p.watchServer.read(ctx) })
	if err != nil {
		log.Warn("could not read the server watch state", "error", err)
		return nil, fmt.Errorf("read the server watch state: %w", err)
	}
	// A part nobody wants is forgotten, so switching it on later starts from
	// how things stand then.
	if !wantRequests {
		st.Requests = nil
	}
	if !wantIssues {
		st.Issues = nil
	}
	if !wantLibrary {
		st.Library = nil
	}
	if !wantRequests && !wantIssues && !wantLibrary {
		if err := p.watchServer.write(ctx, st); err != nil {
			log.Warn("could not clear the server watch state", "error", err)
		}
		return map[string]any{"status": "skipped: no admin has request, problem report or library alerts on"}, nil
	}
	base, err := waitForHost(ctx, func() (string, error) { return p.siloBase(ctx) })
	if err != nil {
		return nil, err
	}
	key := cfg.MonitorAPIKey

	lctx, cancel := context.WithTimeout(ctx, taskLookupBudget)
	next := &watchState{Requests: st.Requests, Issues: st.Issues, Library: st.Library}
	var alerts []watchAlert
	var mu sync.Mutex
	var errs []error
	var wg sync.WaitGroup
	part := func(name string, run func() ([]watchAlert, error)) {
		wg.Go(func() {
			found, err := run()
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", name, err))
				return
			}
			alerts = append(alerts, found...)
		})
	}
	if wantRequests {
		part("requests", func() ([]watchAlert, error) {
			r, found, err := p.pollRequests(lctx, log, base, key, st.Requests, now)
			if err == nil {
				next.Requests = r
			}
			return found, err
		})
	}
	if wantIssues {
		part("problem reports", func() ([]watchAlert, error) {
			r, found, err := p.pollIssues(lctx, base, key, st.Issues, now)
			if err == nil {
				next.Issues = r
			}
			return found, err
		})
	}
	if wantLibrary {
		part("library", func() ([]watchAlert, error) {
			r, found, err := p.pollLibrary(lctx, base, key, st.Library, now)
			if err == nil {
				next.Library = r
			}
			return found, err
		})
	}
	wg.Wait()
	cancel()
	for _, err := range errs {
		if isKeyError(err) {
			p.warnKeyRefused(log, err)
			return map[string]any{"status": "skipped: Silo refused the read-only key"}, nil
		}
		log.Warn("could not read part of Silo for the server watch", "error", err)
	}

	// Address each alert to the admins who want it, check they're still
	// admins, and send.
	var candidates []*recipient
	byRecipient := map[*recipient]*watchAlert{}
	for i := range alerts {
		a := &alerts[i]
		for _, admin := range admins {
			if !admin.alert(a.kind).Enabled {
				continue
			}
			r := newRecipient(admin, a.kind, a.key)
			r.vars, r.link = a.vars, a.link
			candidates, byRecipient[r] = append(candidates, r), a
		}
	}
	failedParts := map[string]bool{}
	sent := 0
	if len(candidates) > 0 {
		cctx, ccancel := context.WithTimeout(ctx, taskLookupBudget)
		confirmed, stop, confirmAgain := p.confirmAdmins(cctx, log, base, key, candidates)
		ccancel()
		if stop {
			return map[string]any{"status": "skipped: Silo refused the read-only key"}, nil
		}
		if confirmAgain {
			// Someone's role couldn't be checked: try their alerts again.
			for _, r := range candidates {
				if !slices.Contains(confirmed, r) {
					failedParts[byRecipient[r].part] = true
				}
			}
		}
		kept, readAgain, err := p.dropHandled(ctx, log, confirmed)
		if err != nil {
			log.Warn("could not read handled events", "error", err)
			return nil, fmt.Errorf("read handled events: %w", err)
		}
		if readAgain {
			for _, r := range confirmed {
				if !slices.Contains(kept, r) {
					failedParts[byRecipient[r].part] = true
				}
			}
		}
		p.attachWatchPosters(ctx, kept, byRecipient)
		for r, retry := range p.sendAll(ctx, log, kept, now, 2) {
			if retry {
				failedParts[byRecipient[r].part] = true
			} else {
				sent++
			}
		}
	}

	// Keep a part's old state when its alerts didn't all go out, so the next
	// run finds them again.
	if failedParts["requests"] {
		next.Requests = st.Requests
	}
	if failedParts["issues"] {
		next.Issues = st.Issues
	}
	if failedParts["library"] {
		next.Library = st.Library
	}
	wctx, wcancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer wcancel()
	if err := p.watchServer.write(wctx, next); err != nil {
		log.Warn("could not save the server watch state", "error", err)
	}
	if len(failedParts) > 0 {
		return nil, errors.New("some request, problem report or library alerts couldn't be sent yet; the next run will try again")
	}
	out := map[string]any{"status": "ok", "alerts_found": len(alerts), "alerts_handled": sent}
	if len(errs) > 0 {
		out["status"] = "partial: some of Silo couldn't be read"
	}
	if next.Library != nil {
		out["library_titles_waiting"] = len(next.Library.Pending) + next.Library.Extra
	}
	return out, nil
}

// attachWatchPosters fetches each alert's poster once, for the recipients
// whose admin attaches posters.
func (p *Plugin) attachWatchPosters(ctx context.Context, recipients []*recipient, byRecipient map[*recipient]*watchAlert) {
	type image struct {
		data []byte
		kind string
	}
	fetched := map[*watchAlert]*image{}
	for _, r := range recipients {
		a := byRecipient[r]
		if !r.admin.AttachPoster || a.poster == nil {
			continue
		}
		img, ok := fetched[a]
		if !ok {
			pctx, cancel := context.WithTimeout(ctx, p.posterTimeout)
			data, kind := a.poster(pctx)
			cancel()
			img = &image{data, kind}
			fetched[a] = img
		}
		r.poster, r.posterType = img.data, img.kind
	}
}

// --- Requests ---

// pollRequests reads the queue and works out the request alerts. st is nil
// when the watch hasn't seen the queue yet: it's then only recorded.
func (p *Plugin) pollRequests(ctx context.Context, log *slog.Logger, base, key string, st *requestWatch, now time.Time) (*requestWatch, []watchAlert, error) {
	var latest, waiting, moving []siloMediaRequest
	var errLatest, errWaiting, errMoving error
	var wg sync.WaitGroup
	wg.Go(func() {
		// Newest first: stop paging once a page reaches what was seen.
		latest, errLatest = p.silo.Requests(ctx, base, key, "", func(page []siloMediaRequest) bool {
			return st == nil || len(page) == 0 || page[len(page)-1].CreatedAt.Before(st.Since)
		})
	})
	wg.Go(func() { waiting, errWaiting = p.silo.Requests(ctx, base, key, "view=needs_approval", nil) })
	wg.Go(func() { moving, errMoving = p.silo.Requests(ctx, base, key, "view=in_progress", nil) })
	wg.Wait()
	if err := cmp.Or(errLatest, errWaiting, errMoving); err != nil {
		return nil, nil, err
	}

	next := &requestWatch{Open: map[string]openRequest{}}
	for _, list := range [][]siloMediaRequest{waiting, moving} {
		for _, r := range list {
			if r.ID != "" {
				next.Open[r.ID] = openFrom(r)
			}
		}
	}
	// The watermark: the newest request and every request created then.
	if st != nil {
		next.Since, next.AtSince = st.Since, st.AtSince
	}
	for _, r := range latest {
		switch {
		case r.CreatedAt.After(next.Since):
			next.Since, next.AtSince = r.CreatedAt, []string{r.ID}
		case r.CreatedAt.Equal(next.Since) && !slices.Contains(next.AtSince, r.ID):
			next.AtSince = append(next.AtSince, r.ID)
		}
	}
	if st == nil {
		if next.Since.IsZero() {
			next.Since = now
		}
		return next, nil, nil // first look: record, don't announce
	}

	var alerts []watchAlert
	byID := map[string]siloMediaRequest{}
	for _, r := range latest {
		byID[r.ID] = r
		isNew := r.CreatedAt.After(st.Since) || (r.CreatedAt.Equal(st.Since) && !slices.Contains(st.AtSince, r.ID))
		if !isNew || r.ID == "" {
			continue
		}
		alerts = append(alerts, p.requestAlert(ctx, base, key, alertRequestNew, openFrom(r), r, now))
		// A request that failed or finished before a run saw it still
		// gets its own alert.
		switch {
		case r.Outcome == "failed":
			alerts = append(alerts, p.requestAlert(ctx, base, key, alertRequestFailed, openFrom(r), r, now))
		case r.Status == "completed" && r.Outcome == "active":
			alerts = append(alerts, p.requestAlert(ctx, base, key, alertRequestDone, openFrom(r), r, now))
		}
	}

	// A request that was open and isn't any more either reached the library,
	// failed, or was declined or cancelled. Its history says which.
	lookups := 0
	for _, id := range slices.Sorted(maps.Keys(st.Open)) {
		if _, still := next.Open[id]; still {
			continue
		}
		was := st.Open[id]
		r, listed := byID[id]
		fate := ""
		switch {
		case listed && r.Outcome == "failed":
			fate = alertRequestFailed
		case listed && r.Status == "completed":
			fate = alertRequestDone
		case listed:
			// Declined or cancelled: nothing to say.
		case lookups < maxClosedLookups:
			lookups++
			events, err := p.silo.RequestEvents(ctx, base, key, id)
			switch {
			case isNotFound(err):
				// Deleted: nothing to say.
			case err != nil:
				log.Debug("could not read a closed request's history; trying again next run", "error", err)
				next.Open[id] = was
				continue
			default:
				fate = fateOf(events)
			}
		default:
			next.Open[id] = was // read it next run
			continue
		}
		if fate != "" {
			row := siloMediaRequest{ID: id}
			if listed {
				row = r
			}
			alerts = append(alerts, p.requestAlert(ctx, base, key, fate, was, row, now))
		}
	}
	if len(next.Open) > maxOpenRequests {
		for _, id := range oldestFirst(next.Open, func(o openRequest) time.Time { return o.Created })[:len(next.Open)-maxOpenRequests] {
			delete(next.Open, id)
		}
	}
	return next, alerts, nil
}

// fateOf reads how a request left the queue from its history, newest first:
// the request alert it calls for, or "" for a decline, a cancellation or
// anything unknown.
func fateOf(events []siloRequestEvent) string {
	for _, e := range events {
		switch e.Type {
		case "available_in_library", "status_completed":
			return alertRequestDone
		case "outcome_failed":
			return alertRequestFailed
		case "outcome_declined", "outcome_cancelled":
			return ""
		}
	}
	return ""
}

func openFrom(r siloMediaRequest) openRequest {
	return openRequest{
		Status: r.Status, Title: r.Title, Year: r.Year, MediaType: r.MediaType, Seasons: r.Seasons,
		UserID: r.RequestedByUserID, ProfileID: r.RequestedByProfileID, Poster: r.PosterURL,
		TMDB: r.PosterPath, Content: r.LibraryContentID, Created: r.CreatedAt,
	}
}

// requestAlert builds one request alert. r has the live row's extra details
// when the watch read one this run.
func (p *Plugin) requestAlert(ctx context.Context, base, key, kind string, o openRequest, r siloMediaRequest, now time.Time) watchAlert {
	vars := requestVars(o, r)
	who, profile := p.requester(ctx, base, key, o.UserID, o.ProfileID)
	vars["user"], vars["profile"] = cmp.Or(who, "Someone"), profile
	vars["user_profile"] = vars["user"]
	if profile != "" && !strings.EqualFold(profile, who) {
		vars["user_profile"] = vars["user"] + " (" + profile + ")"
	}
	id := cmp.Or(r.ID, o.Title)
	a := watchAlert{kind: kind, key: "request:" + id + "|" + kind, vars: vars, at: now, link: "/admin/requests", part: "requests"}
	if kind == alertRequestDone && cmp.Or(r.LibraryContentID, o.Content) != "" {
		a.link = "/item/" + cmp.Or(r.LibraryContentID, o.Content)
	}
	poster, tmdb := cmp.Or(r.PosterURL, o.Poster), cmp.Or(r.PosterPath, o.TMDB)
	if poster != "" || tmdb != "" {
		a.poster = func(ctx context.Context) ([]byte, string) {
			if poster != "" {
				if data, ct := p.silo.Image(ctx, base, key, poster); data != nil {
					return data, ct
				}
			}
			if strings.HasPrefix(tmdb, "/") {
				return p.fetchPoster(ctx, tmdbPosterBase+tmdb)
			}
			return nil, ""
		}
	}
	return a
}

// requester names who asked: the account and the profile, "" when unknown.
func (p *Plugin) requester(ctx context.Context, base, key, userID, profileID string) (user, profile string) {
	id, err := strconv.Atoi(userID)
	if err != nil || id <= 0 {
		return "", ""
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		if u, err := p.silo.User(ctx, base, key, id); err == nil && u != nil {
			user = u.Username
		}
	})
	if profileID != "" {
		wg.Go(func() {
			profiles, err := p.silo.AccountProfiles(ctx, base, key, id)
			if err != nil {
				return
			}
			for _, pr := range profiles {
				if pr.ID == profileID {
					profile = pr.Name
				}
			}
		})
	}
	wg.Wait()
	return user, profile
}

// requestVars fills a request alert's placeholders.
func requestVars(o openRequest, r siloMediaRequest) map[string]string {
	v := map[string]string{
		"title":      o.Title,
		"year":       "",
		"title_year": o.Title,
		"media_type": requestMediaLabel(o.MediaType),
		"seasons":    seasonsLabel(o.MediaType, o.Seasons),
		"status":     "",
		"source":     "",
		"overview":   shortText(r.Overview, 300),
		"reason":     shortText(r.OutcomeReason, 200),
	}
	if o.Year > 0 {
		v["year"] = strconv.Itoa(o.Year)
		v["title_year"] = o.Title + " (" + v["year"] + ")"
	}
	switch o.Status {
	case "pending":
		v["status"] = "Needs your approval"
	case "approved", "queued", "downloading":
		v["status"] = "Approved automatically"
	}
	if r.Source == "watchlist" {
		v["source"] = "From their watchlist"
	}
	return v
}

func requestMediaLabel(t string) string {
	switch t {
	case "movie":
		return "Movie"
	case "series", "tv":
		return "Series"
	}
	return titleCase(t)
}

// seasonsLabel names the seasons a series request asks for: "All seasons",
// "Season 2", "Seasons 1–3" or "Seasons 1, 3, 5". Empty for a movie.
func seasonsLabel(mediaType string, seasons []int) string {
	if mediaType == "movie" {
		return ""
	}
	if len(seasons) == 0 {
		if mediaType == "series" || mediaType == "tv" {
			return "All seasons"
		}
		return ""
	}
	s := slices.Clone(seasons)
	slices.Sort(s)
	s = slices.Compact(s)
	if len(s) == 1 {
		return "Season " + strconv.Itoa(s[0])
	}
	if s[len(s)-1]-s[0] == len(s)-1 {
		return fmt.Sprintf("Seasons %d–%d", s[0], s[len(s)-1])
	}
	parts := make([]string, len(s))
	for i, n := range s {
		parts[i] = strconv.Itoa(n)
	}
	return "Seasons " + strings.Join(parts, ", ")
}

// --- Problem reports ---

// pollIssues compares the problem report counts with the last ones. New
// problems show up as a higher total (open, fixed and closed together), so
// one reported and another fixed between two runs still counts.
func (p *Plugin) pollIssues(ctx context.Context, base, key string, st *issueWatch, now time.Time) (*issueWatch, []watchAlert, error) {
	counts, err := p.silo.IssueCounts(ctx, base, key)
	if err != nil {
		return nil, nil, err
	}
	total := counts.Open + counts.Resolved + counts.Dismissed
	next := &issueWatch{Open: counts.Open, Total: total}
	if st == nil || !counts.Enabled || total <= st.Total {
		return next, nil, nil
	}
	added := total - st.Total
	vars := map[string]string{
		"count": strconv.FormatInt(added, 10),
		"open":  strconv.FormatInt(counts.Open, 10),
		"what":  "A new problem was reported",
	}
	if added > 1 {
		vars["what"] = strconv.FormatInt(added, 10) + " new problems were reported"
	}
	return next, []watchAlert{{
		kind: alertIssuesNew, key: "issues:" + strconv.FormatInt(total, 10), vars: vars, at: now,
		link: "/admin/issues", part: "issues",
	}}, nil
}

// --- Recently added ---

// pollLibrary collects the titles added since the watermark and, once the
// library has gone quiet for libraryQuiet, turns them into one alert.
func (p *Plugin) pollLibrary(ctx context.Context, base, key string, st *libraryWatch, now time.Time) (*libraryWatch, []watchAlert, error) {
	if st == nil {
		// First look: start from now.
		return &libraryWatch{Since: now}, nil, nil
	}
	items, more, err := p.silo.AddedSince(ctx, base, key, st.Since)
	if err != nil {
		return nil, nil, err
	}
	next := *st
	next.Pending = slices.Clone(st.Pending)
	next.AtSince = slices.Clone(st.AtSince)
	if next.Libs == nil {
		next.Libs = map[string]int{}
	}
	held := map[string]bool{}
	for _, t := range next.Pending {
		held[t.ID] = true
	}
	for _, it := range items {
		if it.ContentID == "" || held[it.ContentID] || it.AddedAt.Before(st.Since) ||
			(it.AddedAt.Equal(st.Since) && slices.Contains(st.AtSince, it.ContentID)) {
			continue
		}
		held[it.ContentID] = true
		next.LastNew = now
		for _, l := range it.LibraryIDs {
			next.Libs[l]++
		}
		if len(next.Pending) >= maxLibraryPending {
			next.Extra++
		} else {
			next.Pending = append(next.Pending, addedTitle{
				ID: it.ContentID, Type: it.Type, Title: it.Title, Year: it.Year, SeriesID: it.SeriesID,
				Series: it.SeriesTitle, Season: it.SeasonNumber, Episode: it.EpisodeNumber, Poster: it.PosterURL,
			})
		}
		switch {
		case it.AddedAt.After(next.Since):
			next.Since, next.AtSince = it.AddedAt, []string{it.ContentID}
		case it.AddedAt.Equal(next.Since):
			next.AtSince = append(next.AtSince, it.ContentID)
		}
	}
	if more {
		// More than one run can read: hold on, the next run reads on.
		next.LastNew = now
	}
	if len(next.Pending)+next.Extra == 0 || now.Sub(next.LastNew) < libraryQuiet {
		return &next, nil, nil
	}
	alert := p.libraryAlert(ctx, base, key, &next, now)
	// The alert is built from what's held; the state that goes with sending
	// it starts empty again.
	sent := next
	sent.Pending, sent.Extra, sent.Libs = nil, 0, nil
	return &sent, []watchAlert{alert}, nil
}

// libraryAlert summarizes the held titles: movies by name, episodes grouped
// by show.
func (p *Plugin) libraryAlert(ctx context.Context, base, key string, l *libraryWatch, now time.Time) watchAlert {
	type show struct {
		name, id string
		eps      []addedTitle
		isNew    bool
	}
	var movies []addedTitle
	shows := map[string]*show{}
	var order []string
	showFor := func(id, name string) *show {
		k := cmp.Or(id, "name:"+strings.ToLower(name))
		s, ok := shows[k]
		if !ok {
			s = &show{name: name, id: id}
			shows[k] = s
			order = append(order, k)
		}
		if s.name == "" {
			s.name = name
		}
		return s
	}
	episodes := 0
	for _, t := range l.Pending {
		switch t.Type {
		case "movie":
			movies = append(movies, t)
		case "series":
			showFor(t.ID, t.Title).isNew = true
		case "episode":
			s := showFor(t.SeriesID, t.Series)
			s.eps = append(s.eps, t)
			episodes++
		}
	}
	var lines []string
	for _, m := range movies {
		line := cmp.Or(m.Title, "Untitled movie")
		if m.Year > 0 {
			line += " (" + strconv.Itoa(m.Year) + ")"
		}
		lines = append(lines, line)
	}
	for _, k := range order {
		s := shows[k]
		name := cmp.Or(s.name, "A show")
		switch {
		case len(s.eps) == 0:
			lines = append(lines, name+" (new show)")
		case len(s.eps) == 1:
			e := s.eps[0]
			lines = append(lines, strings.TrimSpace(name+" "+seasonEpisode(e.Season, e.Episode)+" · "+e.Title))
		default:
			slices.SortFunc(s.eps, func(a, b addedTitle) int {
				return cmp.Or(cmp.Compare(deref(a.Season), deref(b.Season)), cmp.Compare(deref(a.Episode), deref(b.Episode)))
			})
			first, last := s.eps[0], s.eps[len(s.eps)-1]
			line := fmt.Sprintf("%s: %d episodes", name, len(s.eps))
			if r := strings.TrimSpace(seasonEpisode(first.Season, first.Episode) + "–" + seasonEpisode(last.Season, last.Episode)); r != "–" {
				line += " (" + r + ")"
			}
			if s.isNew {
				line += ", new show"
			}
			lines = append(lines, line)
		}
	}
	total := len(lines)
	if len(lines) > maxLibraryLines {
		lines = append(lines[:maxLibraryLines-1], fmt.Sprintf("and %d more", total-maxLibraryLines+1))
	}
	if l.Extra > 0 {
		lines = append(lines, fmt.Sprintf("plus %d more titles", l.Extra))
	}

	var libNames []string
	for _, id := range slices.Sorted(maps.Keys(l.Libs)) {
		if name := p.libraryName(ctx, id); name != "" {
			libNames = append(libNames, name)
		}
	}
	slices.Sort(libNames)

	var summary []string
	if n := len(movies); n > 0 {
		summary = append(summary, plural(n, "movie", "movies"))
	}
	if n := len(shows); n > 0 && episodes == 0 {
		summary = append(summary, plural(n, "show", "shows"))
	}
	if episodes > 0 {
		summary = append(summary, plural(episodes, "episode", "episodes"))
	}
	if len(summary) == 0 {
		summary = append(summary, plural(len(l.Pending)+l.Extra, "title", "titles"))
	}
	ids := make([]string, 0, len(l.Pending))
	for _, t := range l.Pending {
		ids = append(ids, t.ID)
	}
	sum := sha256.Sum256([]byte(strings.Join(ids, ",") + "|" + strconv.Itoa(l.Extra)))
	a := watchAlert{
		kind: alertLibraryAdded, key: "library:" + hex.EncodeToString(sum[:8]), at: now, part: "library",
		vars: map[string]string{
			"summary":   strings.Join(summary, " and "),
			"count":     strconv.Itoa(len(l.Pending) + l.Extra),
			"movies":    strconv.Itoa(len(movies)),
			"episodes":  strconv.Itoa(episodes),
			"shows":     strconv.Itoa(len(shows)),
			"titles":    strings.Join(lines, "\n"),
			"libraries": strings.Join(libNames, ", "),
		},
	}
	// One title: link to it and use its poster. Several: the first poster.
	if total == 1 {
		switch {
		case len(movies) == 1:
			a.link = "/item/" + movies[0].ID
		case len(order) == 1 && shows[order[0]].id != "":
			a.link = "/item/" + shows[order[0]].id
		}
	}
	for _, t := range l.Pending {
		if t.Poster != "" {
			poster := t.Poster
			a.poster = func(ctx context.Context) ([]byte, string) { return p.silo.Image(ctx, base, key, poster) }
			break
		}
	}
	return a
}

func deref(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return strconv.Itoa(n) + " " + many
}
