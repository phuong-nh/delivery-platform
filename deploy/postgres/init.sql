CREATE ROLE orders LOGIN REPLICATION PASSWORD 'orders';

CREATE DATABASE orders OWNER orders;

CREATE ROLE payments REPLICATION LOGIN PASSWORD 'payments';

CREATE DATABASE payments OWNER payments;

CREATE ROLE dispatch LOGIN PASSWORD 'dispatch';

CREATE DATABASE dispatch OWNER dispatch;

CREATE ROLE notifications LOGIN PASSWORD 'notifications';

CREATE DATABASE notifications OWNER notifications;