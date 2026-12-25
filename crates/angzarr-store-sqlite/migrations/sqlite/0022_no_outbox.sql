-- No outbox: a handler sends each message itself and moves its position once
-- every one is answered, so no store keeps a message waiting to be sent.
-- The table goes with its index, and with it any entry still pending; 0003,
-- 0005 and 0012 stay as released.
DROP TABLE outbox;
