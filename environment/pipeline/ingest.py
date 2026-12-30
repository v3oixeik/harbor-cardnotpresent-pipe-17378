"""Ingest stage for card-not-present risk events."""
VALID_CURRENCIES = {"USD", "EUR", "GBP"}

def validate_event(event):
    return None

def dedup_events(events):
    return list(events), []
