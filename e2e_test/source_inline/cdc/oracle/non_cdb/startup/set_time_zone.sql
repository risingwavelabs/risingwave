-- Contract: keep the time zone synchronized with ORACLE_DATABASE_TIME_ZONE in
-- oracle_test_utils.py. A non-CDB applies a new database time zone only on restart, which the
-- test fixtures cannot do over a client connection.
ALTER DATABASE SET TIME_ZONE = '+08:00';
SHUTDOWN IMMEDIATE
STARTUP
ALTER SYSTEM REGISTER;
