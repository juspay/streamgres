-- The role Streamgres connects as: it reads the table and the change stream.
CREATE ROLE app LOGIN REPLICATION PASSWORD 'app';

CREATE TABLE public.tickets (
    id bigint PRIMARY KEY,
    org_id bigint NOT NULL,
    status text NOT NULL
);
INSERT INTO public.tickets VALUES (1, 7, 'open'), (2, 8, 'closed');

GRANT SELECT ON public.tickets TO app;
CREATE PUBLICATION streamgres FOR TABLE public.tickets;
