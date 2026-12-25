package main

import (
	"fmt"
	"strings"
	"unicode"
)

// scheduledShift is the simulator's model of a workforce-scheduling
// ScheduledShift: the dated shift whose opaque, immutable id (a UUIDv7
// string) the fleet carries as scheduled_shift_id NEXT TO the legacy
// free-string shift id (warehouse-planning ADR 0029, wes-work-planning
// ADR 0058, warehouse-ops-agent ADR 0041).
//
// The key is OPTIONAL everywhere. A day whose scenario has no scheduled
// shift (sim.scheduled == nil, the default) sends exactly what it always
// sent. Nothing here calls workforce-scheduling: nothing of it is deployed,
// so the id comes from the scenario (-scheduled-shift-id), and the later
// scheduler step that mints a shift fills the same struct.
//
// Only warehouse-planning's labour plan takes the key today
// (PUT /labour-plans/{site_id}/{shift_id}/{path_id}). workforce-management's
// POST /shift-plans and POST /paths/{pathId}/plan-proposals do not: they
// carry shiftId alone, and the day keeps it that way until that contract
// publishes the member.
type scheduledShift struct {
	// ID is workforce-scheduling's scheduled_shift_id.
	ID string
}

// maxScheduledShiftIDLen is the longest id warehouse-ops-agent accepts
// (ADR 0041); the strictest consumer sets the bound the simulator offers.
const maxScheduledShiftIDLen = 128

// validScheduledShiftID reports why id cannot be offered as a
// scheduled_shift_id: empty, surrounding whitespace, a control character, or
// longer than the strictest consumer takes. A refused id is a configuration
// error: a service would answer 400 on it, which is no finding of the fleet.
func validScheduledShiftID(id string) error {
	switch {
	case id == "":
		return fmt.Errorf("scheduled shift id is empty")
	case strings.TrimSpace(id) != id:
		return fmt.Errorf("scheduled shift id %q has leading or trailing whitespace", id)
	case len(id) > maxScheduledShiftIDLen:
		return fmt.Errorf("scheduled shift id is %d characters, at most %d are accepted", len(id), maxScheduledShiftIDLen)
	}
	for _, r := range id {
		if unicode.IsControl(r) {
			return fmt.Errorf("scheduled shift id %q holds a control character", id)
		}
	}
	return nil
}

// scheduledShiftFromConfig is the scenario's scheduled shift: nil when the
// scenario names none (the legacy day).
func scheduledShiftFromConfig(cfg config) *scheduledShift {
	if cfg.scheduledShiftID == "" {
		return nil
	}
	return &scheduledShift{ID: cfg.scheduledShiftID}
}
