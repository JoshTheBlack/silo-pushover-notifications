package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"google.golang.org/protobuf/types/known/structpb"
)

// Pushover as a Silo notification destination (notification_channel.v1,
// SDK v0.35). A profile adds it under Silo's own notification settings, on
// any Silo client, next to webhooks and email. Silo then decides what the
// profile hears (new episodes, request updates, watchlist arrivals), queues
// each message, retries it and turns the destination off when its settings
// stop working; the plugin only checks a destination's settings and sends one
// rendered message.
//
// The Pushover page (Apps > Pushover) keeps working: it has the per-type
// wording, merged season drops and quiet hours a destination form can't
// hold. A profile that set up both with the same Pushover user key gets each
// notification once: the destination skips what the page's settings already
// send.

const capChannel = "pushover"

// Destination settings, as the destination form names them.
const (
	destUserKey  = "user_key"
	destAppToken = "app_token"
	destDevice   = "device"
	destSound    = "sound"
	destPriority = "priority"
	destPoster   = "attach_poster"

	// destSoundDefault leaves the sound to the Pushover account.
	destSoundDefault = "default"
)

// channelServer answers Silo's notification channel calls.
type channelServer struct {
	pluginv1.UnimplementedNotificationChannelServer
	plugin *Plugin
}

// destination is one destination's saved settings.
type destination struct {
	UserKey, AppToken, Device, Sound string
	Priority                         int
	AttachPoster                     bool
}

func parseDestination(cfg *structpb.Struct) destination {
	f := cfg.GetFields()
	d := destination{
		UserKey:      strings.TrimSpace(f[destUserKey].GetStringValue()),
		AppToken:     strings.TrimSpace(f[destAppToken].GetStringValue()),
		Device:       strings.TrimSpace(f[destDevice].GetStringValue()),
		Sound:        strings.TrimSpace(f[destSound].GetStringValue()),
		AttachPoster: true,
	}
	if v, ok := f[destPoster]; ok {
		d.AttachPoster = v.GetBoolValue()
	}
	if d.Sound == destSoundDefault {
		d.Sound = ""
	}
	// The form keeps priority as a string so its options are exact.
	if v, ok := f[destPriority]; ok {
		switch v.GetKind().(type) {
		case *structpb.Value_NumberValue:
			d.Priority = int(v.GetNumberValue())
		default:
			d.Priority, _ = strconv.Atoi(strings.TrimSpace(v.GetStringValue()))
		}
	}
	d.Priority = min(max(d.Priority, -2), 1)
	return d
}

// token is the application token a destination sends with: its own, or the
// server's shared one.
func (d destination) token(cfg adminConfig) string {
	if d.AppToken != "" {
		return d.AppToken
	}
	return cfg.DefaultAppToken
}

// problem is what's wrong with the settings as entered, "" when nothing.
func (d destination) problem(cfg adminConfig) string {
	switch {
	case !pushoverKeyPattern.MatchString(d.UserKey):
		return "A Pushover user key is 30 letters and digits. Copy it from the top of the Pushover app or pushover.net."
	case d.AppToken != "" && !pushoverKeyPattern.MatchString(d.AppToken):
		return "A Pushover application token is 30 letters and digits."
	case d.token(cfg) == "":
		return "This server has no shared Pushover application token. Enter your own application token, or ask your Silo admin to add a shared one."
	case !pushoverDevicePattern.MatchString(d.Device):
		return "Device names are letters, digits, hyphens and underscores, separated by commas."
	case !pushoverSoundPattern.MatchString(d.Sound):
		return "That sound name isn't valid."
	}
	return ""
}

// ValidateDestination checks the settings with Pushover before Silo saves
// them. It creates nothing anywhere.
func (s *channelServer) ValidateDestination(ctx context.Context, req *pluginv1.ValidateNotificationDestinationRequest) (*pluginv1.ValidateNotificationDestinationResponse, error) {
	cfg := s.plugin.config()
	d := parseDestination(req.GetConfig())
	if msg := d.problem(cfg); msg != "" {
		return &pluginv1.ValidateNotificationDestinationResponse{Message: msg}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	devices, _, err := s.plugin.pushover.Validate(ctx, d.token(cfg), d.UserKey)
	if err != nil {
		var perr *pushoverError
		if errors.As(err, &perr) && !perr.Retryable && perr.HTTPStatus >= 400 && perr.HTTPStatus < 500 {
			return &pluginv1.ValidateNotificationDestinationResponse{Message: "Pushover didn't accept these settings: " + strings.Join(perr.Errors, "; ")}, nil
		}
		// Pushover couldn't be asked: Silo answers 503 and the user tries
		// again.
		return nil, errors.New("couldn't reach Pushover to check the settings")
	}
	for _, name := range strings.Split(d.Device, ",") {
		if name = strings.TrimSpace(name); name != "" && len(devices) > 0 && !containsFold(devices, name) {
			return &pluginv1.ValidateNotificationDestinationResponse{
				Message: "Your Pushover account has no device named " + strconv.Quote(name) + ". Its devices: " + strings.Join(devices, ", ") + ".",
			}, nil
		}
	}
	return &pluginv1.ValidateNotificationDestinationResponse{Valid: true}, nil
}

func containsFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}

// SendNotification sends one message Silo rendered.
func (s *channelServer) SendNotification(ctx context.Context, req *pluginv1.SendNotificationRequest) (*pluginv1.SendNotificationResponse, error) {
	p := s.plugin
	cfg := p.config()
	d := parseDestination(req.GetConfig())
	log := p.logger.With("destination_id", req.GetDestinationId(), "type", req.GetMessage().GetType(), "attempt", req.GetAttempt())
	if msg := d.problem(cfg); msg != "" {
		return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DESTINATION_INVALID, msg, 0), nil
	}
	m := req.GetMessage()

	// Silo can send a message twice (a server dies mid-send); Pushover has no
	// idempotency key, so the plugin remembers what went out.
	key := "destination:" + req.GetDeliveryKey()
	if !req.GetTest() && req.GetDeliveryKey() != "" {
		if seen, err := p.handled.Seen(ctx, key); err == nil && seen {
			return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DELIVERED, "", 0), nil
		}
		if p.pageSends(ctx, m, d) {
			log.Debug("skipping: the profile's Pushover page settings already send this to the same user key")
			return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DELIVERED, "", 0), nil
		}
	}

	msg := pushoverMessage{
		Token:    d.token(cfg),
		User:     d.UserKey,
		Title:    m.GetTitle(),
		Message:  m.GetBody(),
		Device:   d.Device,
		Sound:    d.Sound,
		Priority: d.Priority,
	}
	if msg.Message == "" {
		msg.Message = msg.Title
	}
	if req.GetTest() && msg.Title == "" {
		msg.Title = "Silo test notification"
	}
	if ts := m.GetCreatedAt(); ts != nil && ts.IsValid() {
		msg.Timestamp = ts.AsTime()
	}
	if u := m.GetUrl(); u != "" {
		msg.URL, msg.URLTitle = u, "Open in Silo"
	}
	if d.AttachPoster && m.GetImageUrl() != "" {
		pctx, cancel := context.WithTimeout(ctx, p.posterTimeout)
		msg.Attachment, msg.AttachmentType = p.fetchPoster(pctx, m.GetImageUrl())
		cancel()
	}

	err := p.pushover.Send(ctx, msg)
	var perr *pushoverError
	switch {
	case err == nil:
		if !req.GetTest() && req.GetDeliveryKey() != "" {
			p.recordHandled(ctx, log, key)
		}
		return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DELIVERED, "", 0), nil
	case !errors.As(err, &perr) || perr.Retryable:
		return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_RETRY, "Couldn't reach Pushover.", 0), nil
	case perr.HTTPStatus == 429:
		// The application's monthly messages are used up: wait for the reset.
		return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_RETRY,
			"The Pushover application has used its messages for this month.", p.untilQuotaReset(ctx, msg.Token)), nil
	case destinationRefused(perr):
		return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_DESTINATION_INVALID,
			"Pushover refused these settings: "+strings.Join(perr.Errors, "; "), 0), nil
	}
	return channelOutcome(pluginv1.NotificationSendOutcome_NOTIFICATION_SEND_OUTCOME_FAILED,
		"Pushover refused this message: "+perr.Error(), 0), nil
}

// destinationRefused reports whether Pushover's own answer says the user
// key, token or device is wrong, as opposed to this one message.
func destinationRefused(perr *pushoverError) bool {
	if perr.HTTPStatus != 400 {
		return false
	}
	for _, e := range perr.Errors {
		e = strings.ToLower(e)
		if strings.Contains(e, "user") || strings.Contains(e, "token") || strings.Contains(e, "device") {
			return true
		}
	}
	return false
}

// untilQuotaReset is how many seconds remain until Pushover refills the
// token's monthly quota, as last seen; at most a day, since Silo calls again
// within six hours anyway.
func (p *Plugin) untilQuotaReset(ctx context.Context, token string) int32 {
	reset := time.Time{}
	if e, ok := p.quota.get(ctx, token); ok && e.Reset > 0 {
		reset = time.Unix(e.Reset, 0)
	} else {
		now := time.Now().UTC()
		reset = time.Date(now.Year(), now.Month()+1, 1, 0, 0, 0, 0, time.UTC)
	}
	wait := time.Until(reset)
	return int32(min(max(wait, time.Minute), 24*time.Hour) / time.Second)
}

// pageSends reports whether the profile's Pushover page settings already
// send this notification to the same user key, through notification.created.
func (p *Plugin) pageSends(ctx context.Context, m *pluginv1.NotificationMessage, d destination) bool {
	details := m.GetDetails().GetFields()
	profileID := details["profile_id"].GetStringValue()
	if profileID == "" {
		return false
	}
	settings, found, err := p.store.Get(ctx, profileID)
	if err != nil || !found || !settings.Enabled || settings.UserKey != d.UserKey {
		return false
	}
	if !settings.ownedBy(details["user_id"].GetStringValue()) {
		return false
	}
	return settings.typeSettings(notificationTypeByKey(m.GetType()).Key).Enabled
}

func channelOutcome(o pluginv1.NotificationSendOutcome, message string, retryAfter int32) *pluginv1.SendNotificationResponse {
	return &pluginv1.SendNotificationResponse{Outcome: o, Message: message, RetryAfterSeconds: retryAfter}
}
