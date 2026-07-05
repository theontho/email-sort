CREATE INDEX IF NOT EXISTS idx_emails_unsubscribe_scan
ON emails(date DESC, sender, sender_domain)
WHERE sender IS NOT NULL
  AND sender != ''
  AND (list_unsubscribe IS NOT NULL OR body_unsubscribe_links IS NOT NULL)
  AND (dmarc_fail = 0 OR dmarc_arc_override = 1);
