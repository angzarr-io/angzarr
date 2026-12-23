-- No change feed: every follower is told of a commit as it lands, and
-- nothing reads the list of recent changes. 0007's tables and 0015's go;
-- 0007 and 0015 themselves stay as released.
DROP TABLE feed_cursors;
DROP TABLE changes;
DROP TABLE feed;
