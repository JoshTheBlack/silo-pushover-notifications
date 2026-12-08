package main

import (
	"testing"

	publicmanifest "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/manifest"
)

// The manifest passes the SDK's own checks: it loads (and validates), every
// subscription names an event hosts deliver, the Pushover destination form
// is one a host can render and save, and every scheduled task has a default
// schedule so admins don't have to bind it.
func TestManifestPassesSDKChecks(t *testing.T) {
	m, err := publicmanifest.LoadWithChecksum(manifestJSON, "")
	if err != nil {
		t.Fatal(err)
	}
	if problems := publicmanifest.SubscriptionProblems(m); len(problems) > 0 {
		t.Fatalf("subscription problems: %v", problems)
	}
	if !m.GetStayRunning() {
		t.Fatal("stay_running is off: an idle stop would end the season-drop flusher's timer")
	}
	seen := map[string]bool{}
	for _, c := range m.GetCapabilities() {
		seen[c.GetType()+"/"+c.GetId()] = true
		switch c.GetType() {
		case "notification_channel.v1":
			if c.GetId() != capChannel {
				t.Fatalf("channel capability id = %q", c.GetId())
			}
			if err := publicmanifest.ValidateDestinationSchema(c.GetNotificationChannel().GetDestinationSchema()); err != nil {
				t.Fatalf("destination form: %v", err)
			}
		case "scheduled_task.v1":
			if c.GetScheduledTask().GetDefaultTrigger().GetType() != "interval" {
				t.Fatalf("task %s has no default interval trigger", c.GetId())
			}
		}
	}
	for _, want := range []string{"scheduled_task.v1/" + capHealthCheck, "scheduled_task.v1/" + capWeeklyDigest, "scheduled_task.v1/" + capServerWatch, "notification_channel.v1/" + capChannel} {
		if !seen[want] {
			t.Fatalf("manifest lacks %s", want)
		}
	}
}
