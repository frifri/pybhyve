"""Define constants for the BHyve component."""
API_HOST = "https://api.orbitbhyve.com"
WS_HOST = "wss://api.orbitbhyve.com/v1/events"

LOGIN_PATH = "/v1/session"
DEVICES_PATH = "/v1/devices"
DEVICE_HISTORY_PATH = "/v1/watering_events/{}"
TIMER_PROGRAMS_PATH = "/v1/sprinkler_timer_programs"

EVENT_DEVICE_IDLE = "device_idle"
EVENT_WATERING_COMPLETE = "watering_complete"
EVENT_WATERING_IN_PROGRESS = "watering_in_progress_notification"

API_POLL_PERIOD = 300
