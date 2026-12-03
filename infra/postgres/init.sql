-- One Postgres instance, a database per service: no service reads another one's tables.
CREATE DATABASE gateway;
CREATE DATABASE processing;
CREATE DATABASE notification;
