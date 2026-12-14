-- ContextForge: database layout for Phase 1.
--
--   olist_source  Raw Olist CSVs, loaded as-is. Read-only "history" the simulator replays.
--   shop          The operational OLTP database of our fictional marketplace. The simulator
--                 writes here, and in Phase 2 Debezium captures every change from it (CDC).
--   sim           Bookkeeping for the simulator (replay checkpoint). Not captured by CDC.

CREATE SCHEMA IF NOT EXISTS olist_source;
CREATE SCHEMA IF NOT EXISTS shop;
CREATE SCHEMA IF NOT EXISTS sim;
